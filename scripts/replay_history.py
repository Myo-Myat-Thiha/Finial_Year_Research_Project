"""Apply later existing Wikimedia revisions to PRIMARY only.

One batch is one NEW PostgreSQL transaction. This is not Wikimedia's original
transaction history. Run prepare_initial_state.py before repeating this script.
"""
import argparse
import json
from db import ROOT, connect

UPSERT = '''INSERT INTO wiki_pages
 (page_id, revision_id, revision_ts, content_sha1, content)
 VALUES (%s, %s, %s, %s, %s)
 ON CONFLICT (page_id) DO UPDATE SET
 revision_id=EXCLUDED.revision_id,
 revision_ts=EXCLUDED.revision_ts,
 content_sha1=EXCLUDED.content_sha1,
 content=EXCLUDED.content'''

def main():
    p = argparse.ArgumentParser()
    p.add_argument('--batch-size', type=int, default=250)
    args = p.parse_args()
    if args.batch_size < 1:
        p.error('batch size must be > 0')
    manifest_path = ROOT/'data'/'processed'/'experiment_manifest.json'
    manifest = json.loads(manifest_path.read_text())
    boundary = (manifest['cutoff_ts'], manifest['cutoff_revision_id'])
    count = 0
    with connect('primary') as source, connect('primary') as destination:
        with source.cursor(name='event_stream') as s:
            s.itersize = args.batch_size
            s.execute('''SELECT page_id, revision_id, revision_ts, content_sha1, content
                         FROM wiki_revision_events
                         WHERE (revision_ts, revision_id) > (%s, %s)
                         ORDER BY revision_ts, revision_id''', boundary)
            with destination.cursor() as d:
                while True:
                    batch = s.fetchmany(args.batch_size)
                    if not batch:
                        break
                    d.executemany(UPSERT, batch)
                    destination.commit()
                    count += len(batch)
    print(f'Applied {count:,} authentic recorded revisions to primary.')
    print('Replica remains at S0 unless you have enabled a logical subscription.')

if __name__ == '__main__':
    main()
