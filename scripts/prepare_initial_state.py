"""Construct identical earlier state S0 in both databases from published revisions."""
import argparse
from datetime import datetime
import json
from db import ROOT, connect

def main():
    p = argparse.ArgumentParser()
    p.add_argument('--fraction', type=float, default=0.70,
                   help='Chronological cutoff fraction between 0 and 1')
    args = p.parse_args()
    if not (0 < args.fraction < 1):
        p.error('--fraction must be between 0 and 1')
    with connect('primary') as primary, connect('replica') as replica:
        with primary.cursor() as a:
            a.execute('SELECT count(*) FROM wiki_revision_events')
            count = a.fetchone()[0]
            if count < 2:
                p.error('Import at least two revisions first')
            a.execute('''SELECT revision_ts, revision_id
                         FROM wiki_revision_events
                         ORDER BY revision_ts, revision_id OFFSET %s LIMIT 1''',
                      (int((count - 1) * args.fraction),))
            ts, revision_id = a.fetchone()
            a.execute('TRUNCATE wiki_pages')
            a.execute('''INSERT INTO wiki_pages
                         (page_id, revision_id, revision_ts, content_sha1, content)
                         SELECT DISTINCT ON (page_id)
                           page_id, revision_id, revision_ts, content_sha1, content
                         FROM wiki_revision_events
                         WHERE (revision_ts, revision_id) <= (%s, %s)
                         ORDER BY page_id, revision_ts DESC, revision_id DESC''',
                      (ts, revision_id))
            a.execute('SELECT count(*) FROM wiki_pages')
            initial_count = a.fetchone()[0]
        with replica.cursor() as b:
            b.execute('TRUNCATE wiki_pages')
            with primary.cursor() as a:
                with a.copy('''COPY wiki_pages (page_id, revision_id, revision_ts, content_sha1, content) TO STDOUT''') as source:
                    with b.copy('''COPY wiki_pages (page_id, revision_id, revision_ts, content_sha1, content) FROM STDIN''') as target:
                        for block in source:
                            target.write(block)
    manifest = {
        'cutoff_ts': ts.isoformat(),
        'cutoff_revision_id': revision_id,
        'initial_rows': initial_count,
        'imported_revision_count': count,
        'fraction': args.fraction,
        'definition': 'S0 = last recorded revision per page at or before cutoff'
    }
    output = ROOT/'data'/'processed'/'experiment_manifest.json'
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(manifest, indent=2) + '\n')
    print(f'Created matching S0 with {initial_count:,} rows on both databases.')
    print(f'Cutoff: {ts.isoformat()} (revision {revision_id}).')
    print(f'Manifest: {output}')

if __name__ == '__main__':
    main()
