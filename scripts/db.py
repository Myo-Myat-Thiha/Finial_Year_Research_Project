"""Local PostgreSQL connections; use credentials from untracked .env."""
import os
from pathlib import Path
from dotenv import load_dotenv
import psycopg

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / '.env')

def connect(which='primary'):
    if which not in ('primary', 'replica'):
        raise ValueError('Expected primary or replica')
    return psycopg.connect(
        host='127.0.0.1',
        port=int(os.getenv('PRIMARY_PORT' if which == 'primary' else 'REPLICA_PORT',
                           '5433' if which == 'primary' else '5434')),
        dbname=os.getenv('POSTGRES_DB', 'tcds'),
        user=os.getenv('POSTGRES_USER', 'tcds'),
        password=os.environ['POSTGRES_PASSWORD'],
    )
