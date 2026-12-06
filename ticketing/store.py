"""SQLite state machine: one independent durable database per replica.

The commands are intentionally order-dependent. Part 2 provides per-sender
FIFO, NOT an agreement protocol for commands from concurrent senders.
"""
import json
import sqlite3
import threading
from pathlib import Path


def validate_command(command):
    if not isinstance(command, dict):
        raise ValueError('Command must be a JSON object')
    needed = ('command_id', 'op', 'event_id', 'seat_id', 'customer')
    if any(not isinstance(command.get(key), str) or not command[key].strip()
           or len(command[key]) > 120 for key in needed):
        raise ValueError('Invalid/missing command fields')
    if command['op'] not in ('RESERVE', 'CANCEL'):
        raise ValueError('Unknown operation')
    return command


class TicketStore:
    def __init__(self, db_file, seats):
        self.db_file = Path(db_file)
        self.db_file.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.conn = sqlite3.connect(str(self.db_file), check_same_thread=False, timeout=5)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute('PRAGMA busy_timeout=5000')
        with self.conn:
            self.conn.executescript('''
                CREATE TABLE IF NOT EXISTS seats (
                    event_id TEXT NOT NULL,
                    seat_id TEXT NOT NULL,
                    holder TEXT,
                    PRIMARY KEY (event_id, seat_id)
                );
                CREATE TABLE IF NOT EXISTS applied_commands (
                    command_id TEXT PRIMARY KEY,
                    sender TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    payload TEXT NOT NULL,
                    result TEXT NOT NULL
                );
            ''')
            for event_id, seat_id in seats:
                self.conn.execute(
                    'INSERT OR IGNORE INTO seats (event_id, seat_id) VALUES (?, ?)',
                    (event_id, seat_id)
                )

    def apply(self, sender, seq, command):
        validate_command(command)
        payload = json.dumps(command, sort_keys=True, ensure_ascii=False)
        with self.lock, self.conn:
            prior = self.conn.execute(
                'SELECT sender, seq, payload, result FROM applied_commands WHERE command_id = ?',
                (command['command_id'],)
            ).fetchone()
            if prior:
                if prior['payload'] != payload or prior['sender'] != sender or prior['seq'] != seq:
                    raise ValueError('Conflicting reuse of command_id')
                return json.loads(prior['result'])
            seat = self.conn.execute(
                'SELECT holder FROM seats WHERE event_id=? AND seat_id=?',
                (command['event_id'], command['seat_id'])
            ).fetchone()
            customer = command['customer']
            if seat is None:
                result = {'status': 'REJECTED', 'reason': 'UNKNOWN_SEAT'}
            elif command['op'] == 'RESERVE':
                if seat['holder'] is None:
                    self.conn.execute(
                        'UPDATE seats SET holder=? WHERE event_id=? AND seat_id=?',
                        (customer, command['event_id'], command['seat_id'])
                    )
                    result = {'status': 'ACCEPTED', 'reason': 'RESERVED'}
                else:
                    result = {'status': 'REJECTED', 'reason': 'SEAT_OCCUPIED'}
            else:
                if seat['holder'] == customer:
                    self.conn.execute(
                        'UPDATE seats SET holder=NULL WHERE event_id=? AND seat_id=?',
                        (command['event_id'], command['seat_id'])
                    )
                    result = {'status': 'ACCEPTED', 'reason': 'CANCELLED'}
                else:
                    result = {'status': 'REJECTED', 'reason': 'NOT_OWNER_OR_FREE'}
            self.conn.execute(
                'INSERT INTO applied_commands(command_id, sender, seq, payload, result) '
                'VALUES(?, ?, ?, ?, ?)',
                (command['command_id'], sender, seq, payload,
                 json.dumps(result, sort_keys=True))
            )
            return result

    def snapshot(self):
        with self.lock:
            seats = [dict(row) for row in self.conn.execute(
                'SELECT event_id, seat_id, holder FROM seats ORDER BY event_id, seat_id'
            )]
            return seats

    def history(self):
        with self.lock:
            rows = self.conn.execute(
                'SELECT command_id, sender, seq, payload, result FROM applied_commands '
                'ORDER BY rowid'
            )
            return [dict(command_id=r['command_id'], sender=r['sender'], seq=r['seq'],
                         command=json.loads(r['payload']), result=json.loads(r['result']))
                    for r in rows]

    def close(self):
        with self.lock:
            self.conn.close()
