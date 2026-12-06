"""Run real multi-process, SQLite-backed ticket replicas with UDP multicast.

Examples:
  python run_ticketing.py --scenario independent
  python run_ticketing.py --scenario conflict --drop-data-every 2 --drop-ack-every 3
  python run_ticketing.py --scenario workflow
  python run_ticketing.py --plan examples/my_plan.json
"""
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path

from rpc_utils import rpc_client
from ticketing.scenarios import scenario, validate_plan

ROOT = Path(__file__).resolve().parent


def free_port(udp=False):
    typ = socket.SOCK_DGRAM if udp else socket.SOCK_STREAM
    with socket.socket(socket.AF_INET, typ) as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def check_ready(port, proc, timeout=12):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        if proc.poll() is not None:
            raise RuntimeError(f'Process exited with {proc.returncode}: {proc.args}')
        try:
            with rpc_client('127.0.0.1', port, timeout=0.4) as rpc:
                if rpc.ping():
                    return
        except Exception:
            time.sleep(0.05)
    raise TimeoutError(f'RPC service on {port} did not start')


def validate_delivery(log, counts):
    next_seq = {pid: 0 for pid in counts}
    violations = []
    observed = []
    for index, record in enumerate(log):
        sender, seq = record['sender'], record['seq']
        if sender not in next_seq or seq != next_seq[sender]:
            violations.append({'index': index, 'sender': sender, 'seq': seq})
        else:
            next_seq[sender] += 1
        observed.append((sender, seq))
    expected = Counter((pid, i) for pid, count in counts.items() for i in range(count))
    return {
        'fifo_valid': not violations,
        'complete': Counter(observed) == expected,
        'violations': violations,
        'delivered': len(log),
    }


class TicketCluster:
    def __init__(self, output_dir, seats, peer_ids=('A', 'B', 'C'),
                 drop_data_every=0, drop_ack_every=0):
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.seats = seats
        self.peer_ids = list(peer_ids)
        self.drop_data_every = drop_data_every
        self.drop_ack_every = drop_ack_every
        self.procs = []
        self.handles = []
        self.endpoints = {}
        self.group_port = None

    def launch(self, name, *args):
        handle = (self.output_dir / f'{name}.log').open('w', encoding='utf-8')
        self.handles.append(handle)
        proc = subprocess.Popen([sys.executable, '-u', str(ROOT / args[0]),
                                 *map(str, args[1:])], cwd=ROOT, stdout=handle,
                                stderr=subprocess.STDOUT)
        self.procs.append((name, proc))
        return proc

    def start(self):
        self.group_port = free_port()
        manager = self.launch('group', 'GroupMngr.py', '--bind', '127.0.0.1',
                              '--port', self.group_port)
        check_ready(self.group_port, manager)
        for pid in self.peer_ids:
            udp_port, rpc_port = free_port(udp=True), free_port()
            self.endpoints[pid] = rpc_port
            proc = self.launch(f'peer-{pid}', 'ticketing_peer.py',
                               '--peer-id', pid, '--bind', '127.0.0.1',
                               '--group-port', self.group_port,
                               '--udp-port', udp_port, '--rpc-port', rpc_port,
                               '--db', self.output_dir / f'replica-{pid}.sqlite3',
                               '--seats', json.dumps(self.seats),
                               '--drop-data-every', self.drop_data_every,
                               '--drop-ack-every', self.drop_ack_every)
            check_ready(rpc_port, proc)
        with rpc_client('127.0.0.1', self.group_port) as rpc:
            members = rpc.list_peers()
        if len(members) != len(self.peer_ids):
            raise RuntimeError('Membership mismatch')
        return members

    def _call(self, pid, method, *args):
        with rpc_client('127.0.0.1', self.endpoints[pid], timeout=8) as rpc:
            return getattr(rpc, method)(*args)

    def run_round(self, scripts, members, timeout=40):
        counts = {pid: len(scripts[pid]) for pid in self.peer_ids}
        round_id = uuid.uuid4().hex
        for pid in self.peer_ids:
            self._call(pid, 'prepare', round_id, members, counts, scripts[pid])
        # Stage ALL local operations before emitting UDP, specifically to show
        # that two independent local commits can disagree after replication.
        for pid in self.peer_ids:
            self._call(pid, 'stage_local', round_id)
        for pid in self.peer_ids:
            self._call(pid, 'start_multicast', round_id)
        until = time.monotonic() + timeout
        while True:
            status = {pid: self._call(pid, 'get_status') for pid in self.peer_ids}
            errors = {pid: v.get('error') for pid, v in status.items() if v.get('error')}
            if errors:
                raise RuntimeError(f'Multicast error: {errors}')
            if all(s.get('completed') for s in status.values()):
                break
            if time.monotonic() >= until:
                raise TimeoutError(f'Round timed out; last status={status}')
            time.sleep(0.10)
        log = {pid: self._call(pid, 'read_log') for pid in self.peer_ids}
        states = {pid: self._call(pid, 'read_state') for pid in self.peer_ids}
        validations = {pid: validate_delivery(log[pid], counts) for pid in self.peer_ids}
        if not all(v['fifo_valid'] and v['complete'] for v in validations.values()):
            raise RuntimeError(f'FIFO/completeness failure: {validations}')
        states_equal = all(states[pid] == states[self.peer_ids[0]]
                           for pid in self.peer_ids[1:])
        return {
            'round': round_id, 'counts_by_sender': counts,
            'fifo_valid': True, 'complete': True, 'states_equal': states_equal,
            'validation_by_replica': validations, 'states': states,
            'logs': log, 'stats': status,
            'retransmissions': sum(s['retransmissions'] for s in status.values()),
        }

    def read_state(self, pid):
        return self._call(pid, 'read_state')

    def close(self):
        for _, proc in reversed(self.procs):
            if proc.poll() is None:
                proc.terminate()
        for _, proc in reversed(self.procs):
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3)
        for handle in self.handles:
            handle.close()
        self.handles.clear()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def execute(plan, *, output_dir, peer_ids=('A', 'B', 'C'),
            drop_data_every=0, drop_ack_every=0, timeout=40):
    plan = validate_plan(plan, peer_ids)
    out = Path(output_dir)
    if out.exists() and any(out.iterdir()):
        raise ValueError(f'Output directory already contains files: {out}')
    print(f'Initializing {len(peer_ids)} SQLite replicas and UDP/XML-RPC services...', flush=True)
    with TicketCluster(out, plan['seats'], peer_ids, drop_data_every,
                       drop_ack_every) as cluster:
        try:
            members = cluster.start()
            results = []
            for index, scripts in enumerate(plan['rounds'], 1):
                print(f'Round {index}: ' + ', '.join(
                    f'{pid}={len(scripts[pid])} command(s)' for pid in peer_ids), flush=True)
                result = cluster.run_round(scripts, members, timeout)
                results.append(result)
                print(f'  FIFO={result["fifo_valid"]}; complete={result["complete"]}; '
                      f'replicas_equal={result["states_equal"]}; '
                      f'UDP_retransmissions={result["retransmissions"]}', flush=True)
                for pid in peer_ids:
                    holders = [(s['seat_id'], s['holder']) for s in result['states'][pid]
                               if s['holder'] is not None]
                    print(f'  Replica {pid}: {holders or "no occupied seats"}', flush=True)
            manifest = {
                'generated_utc': datetime.now(timezone.utc).isoformat(),
                'members': peer_ids, 'seats': plan['seats'],
                'round_results': results,
                'all_fifo_valid': all(r['fifo_valid'] for r in results),
                'all_complete': all(r['complete'] for r in results),
                'final_states_equal': results[-1]['states_equal'],
            }
            path = out / 'report.json'
            path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding='utf-8')
            print(f'Report: {path}', flush=True)
            return manifest
        except Exception:
            print('Diagnostic logs:', flush=True)
            for name, _ in cluster.procs:
                print(f'  {out / (name + ".log")}', flush=True)
            raise


def main():
    ap = argparse.ArgumentParser(description='Replicated ticket booking system (Part 2)')
    opts = ap.add_mutually_exclusive_group(required=True)
    opts.add_argument('--scenario', choices=['independent', 'fifo', 'conflict', 'workflow'])
    opts.add_argument('--plan', type=Path, help='JSON file with seat definitions and rounds')
    ap.add_argument('--peers', type=int, default=3, help='3-10 independent replicas')
    ap.add_argument('--drop-data-every', type=int, default=1,
                    help='Drop first DATA of every Nth sequence (0 disables)')
    ap.add_argument('--drop-ack-every', type=int, default=3,
                    help='Drop first ACK of every Nth sequence (0 disables)')
    ap.add_argument('--output-dir', type=Path)
    ap.add_argument('--timeout', type=float, default=40)
    args = ap.parse_args()
    if not 3 <= args.peers <= 10:
        ap.error('--peers must be between 3 and 10')
    if args.drop_data_every < 0 or args.drop_ack_every < 0:
        ap.error('Drop flags must be >= 0')
    ids = tuple(chr(ord('A')+i) for i in range(args.peers))
    if args.plan:
        plan = json.loads(args.plan.read_text(encoding='utf-8'))
    else:
        plan = scenario(args.scenario)
        for scripts in plan['rounds']:
            for pid in ids:
                scripts.setdefault(pid, [])
    output_dir = args.output_dir or (ROOT / 'logs' / (
        f'ticketing_{datetime.now().strftime("%Y%m%d_%H%M%S")}_{uuid.uuid4().hex[:6]}'))
    manifest = execute(plan, output_dir=output_dir, peer_ids=ids,
                       drop_data_every=args.drop_data_every,
                       drop_ack_every=args.drop_ack_every,
                       timeout=args.timeout)
    if args.scenario == 'conflict' and manifest['final_states_equal']:
        raise RuntimeError('Expected demonstrable conflict, got equal states')
    if args.scenario in ('independent', 'fifo', 'workflow') and not manifest['final_states_equal']:
        raise RuntimeError('Expected matching states in nonconflicting scenario')
    print('PASS: replication completed; observed consistency is documented.', flush=True)


if __name__ == '__main__':
    main()
