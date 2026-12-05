"""Stream published Wikimedia historical revisions into PostgreSQL staging.

Input: .7z, .bz2, .gz, or XML. No full XML decompression onto disk.
Processing requires formal ethics authorization and approved encrypted storage:
article text itself can include personal information. No usernames, contributor
IDs, IP addresses, titles or comments are extracted.
"""
import argparse
import bz2
from contextlib import contextmanager
import gzip
import os
from pathlib import Path
import shutil
import subprocess
from lxml import etree
from db import connect


def find_7z():
    executable = shutil.which('7z')
    if executable:
        return executable
    if os.name == 'nt':
        roots = (
            os.getenv('ProgramFiles', r'C:\Program Files'),
            os.getenv('ProgramFiles(x86)', r'C:\Program Files (x86)'),
        )
        for root in roots:
            candidate = Path(root) / '7-Zip' / '7z.exe'
            if candidate.is_file():
                return str(candidate)
    raise FileNotFoundError(
        '7-Zip was not found. Install 7-Zip or add its installation folder to PATH.'
    )


@contextmanager
def open_xml(archive):
    proc, stream = None, None
    try:
        if archive.suffix == '.7z':
            proc = subprocess.Popen([find_7z(), 'x', '-so', '-bd', str(archive)],
                                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
            stream = proc.stdout
        elif archive.suffix == '.bz2':
            stream = bz2.open(archive, 'rb')
        elif archive.suffix == '.gz':
            stream = gzip.open(archive, 'rb')
        elif archive.suffix == '.xml':
            stream = archive.open('rb')
        else:
            raise ValueError('Use an .xml, .7z, .bz2 or .gz archive')
        yield stream
    finally:
        if stream:
            stream.close()
        if proc:
            # Terminate if processing stopped after the requested sample limit.
            if proc.poll() is None:
                proc.terminate()
            code = proc.wait()
            # On a complete read, 7z normally returns 0. Nonzero can be expected
            # when deliberately stopping before the complete archive is consumed.

def extract(stream, writer, max_pages, max_revisions):
    count, pages, skipped = 0, 0, 0
    page_info = None
    # lxml iterparse, unlike a full parse(), incrementally consumes the stream.
    context = etree.iterparse(stream, events=('end',),
                              tag=('{*}revision', '{*}page'),
                              no_network=True, resolve_entities=False,
                              huge_tree=True)
    for _, elem in context:
        name = etree.QName(elem).localname
        if name == 'revision':
            if page_info is None:
                page = elem.getparent()
                pid = page.findtext('{*}id')
                namespace = page.findtext('{*}ns')
                page_info = (int(pid), namespace) if pid is not None else None
            if page_info and page_info[1] == '0':
                revision_id = elem.findtext('{*}id')
                timestamp = elem.findtext('{*}timestamp')
                sha1 = elem.findtext('{*}sha1')
                content_node = elem.find('{*}text')
                suppressed = (content_node is None or
                              content_node.get('deleted') is not None or
                              elem.get('deleted') is not None)
                if revision_id is not None and timestamp and not suppressed:
                    content = content_node.text or ''
                    writer.write_row((int(revision_id), page_info[0], timestamp, sha1, content))
                    count += 1
                else:
                    skipped += 1
            # Delete prior sibling elements (including page header once cached)
            # so a page with numerous revisions doesn't accumulate in memory.
            parent = elem.getparent()
            elem.clear()
            while elem.getprevious() is not None:
                del parent[0]
            if max_revisions and count >= max_revisions:
                break
        else:
            if page_info and page_info[1] == '0':
                pages += 1
            page_info = None
            parent = elem.getparent()
            elem.clear()
            if parent is not None:
                while elem.getprevious() is not None:
                    del parent[0]
            if max_pages and pages >= max_pages:
                break
    del context
    return pages, count, skipped

def main():
    p = argparse.ArgumentParser()
    p.add_argument('--archive', required=True, type=Path)
    p.add_argument('--max-pages', type=int, default=3000,
                   help='max completed namespace-0 pages, 0 means unlimited')
    p.add_argument('--max-revisions', type=int, default=150000,
                   help='max real revisions to load, 0 means unlimited')
    p.add_argument('--replace', action='store_true',
                   help='TRUNCATE the old staging data before importing')
    args = p.parse_args()
    if args.max_pages < 0 or args.max_revisions < 0:
        p.error('Limits cannot be negative')
    archive = args.archive.expanduser().resolve()
    if not archive.is_file():
        p.error(f'Missing archive: {archive}')
    print(f'Streaming real revision records from {archive.name}', flush=True)
    with connect() as conn, conn.cursor() as cur:
        cur.execute('SELECT count(*) FROM wiki_revision_events')
        existing = cur.fetchone()[0]
        if existing and not args.replace:
            p.error('The staging table already contains rows; use --replace intentionally')
        if args.replace:
            cur.execute('TRUNCATE wiki_revision_events')
        with cur.copy('COPY wiki_revision_events (revision_id, page_id, revision_ts, content_sha1, content) FROM STDIN') as writer:
            with open_xml(archive) as stream:
                pages, revisions, skipped = extract(
                    stream, writer, args.max_pages, args.max_revisions)
    print(f'Imported {revisions:,} revisions from {pages:,} finished namespace-0 pages.')
    print(f'Skipped {skipped:,} suppressed or incomplete revisions.')
    print('If max-revisions stopped midway through a page, completed-page count understates pages represented.')

if __name__ == '__main__':
    main()
