"""Read-only, exact logical-state comparison of TCDS primary vs replica.

Place this file in your project's scripts/ directory, alongside db.py.
Run from project root: python scripts/verify_state_difference.py

Both database states must remain unchanged during the check. Each database is
read using its own stable REPEATABLE READ snapshot, not a distributed snapshot.
"""
from datetime import datetime, timezone
from pathlib import Path
import argparse
import json
import time

from db import ROOT, connect

QUERY = """
    SELECT page_id, revision_id, revision_ts, content_sha1, content
    FROM wiki_pages
    ORDER BY page_id
"""


def sorted_rows(connection, cursor_name):
    """Stream sorted rows using a server-side cursor; don't load all rows."""
    with connection.cursor(name=cursor_name) as cursor:
        cursor.itersize = 500
        cursor.execute(QUERY)
        yield from cursor


def compare(primary_rows, replica_rows):
    """Merge two sorted row streams into exact INSERT/UPDATE/DELETE counts.

    INSERT: key on primary only; DELETE: key on replica only;
    UPDATE: same key but any non-key column differs.
    These classify the *net repair needed*, not historic individual events.
    """
    sentinel = object()
    primary_iter, replica_iter = iter(primary_rows), iter(replica_rows)
    a = next(primary_iter, sentinel)
    b = next(replica_iter, sentinel)
    result = dict(primary_rows=0, replica_rows=0, missing_on_replica=0,
                  extra_on_replica=0, differing_values=0, identical_rows=0)
    while a is not sentinel or b is not sentinel:
        if b is sentinel or (a is not sentinel and a[0] < b[0]):
            result['primary_rows'] += 1
            result['missing_on_replica'] += 1
            a = next(primary_iter, sentinel)
        elif a is sentinel or b[0] < a[0]:
            result['replica_rows'] += 1
            result['extra_on_replica'] += 1
            b = next(replica_iter, sentinel)
        else:
            result['primary_rows'] += 1
            result['replica_rows'] += 1
            if a[1:] == b[1:]:
                result['identical_rows'] += 1
            else:
                result['differing_values'] += 1
            a = next(primary_iter, sentinel)
            b = next(replica_iter, sentinel)
    result['net_differing_keys'] = (result['missing_on_replica']
                                    + result['extra_on_replica']
                                    + result['differing_values'])
    result['states_equal'] = result['net_differing_keys'] == 0
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', default='results/raw/state_difference_baseline.json',
                        help='Where to save counts (no article text is saved)')
    args = parser.parse_args()
    start = time.perf_counter()
    with connect('primary') as primary, connect('replica') as replica:
        # Start read-only, stable snapshots before executing SELECT queries.
        primary.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        replica.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        result = compare(sorted_rows(primary, 'verify_primary'),
                         sorted_rows(replica, 'verify_replica'))
    result['verification_seconds'] = round(time.perf_counter() - start, 4)
    result['checked_at_utc'] = datetime.now(timezone.utc).isoformat()
    output_path = (ROOT / args.output).resolve()
    if not output_path.is_relative_to(ROOT.resolve()):
        parser.error('Output must be inside the project directory')
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(result, indent=2))
    print(f'Counts saved to {output_path}')
    if result['states_equal']:
        print('Result: States are identical. Replay may not have produced differences.')
    else:
        print('Result: Different states confirmed. Ready for reconciliation work.')


if __name__ == '__main__':
    main()
