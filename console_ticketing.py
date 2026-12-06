"""Interactive terminal for the replicated ticket reservation application.

Each write is a real round of reliable FIFO UDP propagation. Use 'race' for two
concurrent local reservations; it intentionally demonstrates inconsistency.
"""
import argparse
from datetime import datetime
import json
from pathlib import Path
import shlex
import uuid

from run_ticketing import ROOT, TicketCluster
from rpc_utils import rpc_client
from ticketing.scenarios import SEATS, command

HELP = '''Commands:
  reserve PEER SEAT CUSTOMER   Book a seat on the selected replica
  cancel  PEER SEAT CUSTOMER   Cancel your booking through the selected replica
  race    SEAT ANA BRUNO      Concurrent local reservations at A and B
  status  [PEER]              Consult available/occupied seats at each replica
  history PEER                Show applied commands and their results
  help                        Print this help
  quit                        Close all processes

Examples: reserve A A1 Ana | cancel B A1 Ana | race A2 Bruno Carla
'''


def execute_line(cluster, line, peer_ids=('A','B','C'), round_index=0):
    parts = shlex.split(line, posix=True)
    if not parts or parts[0].startswith('#'):
        return round_index, None, False
    name = parts[0].lower()
    if name in ('quit','exit','sair'):
        return round_index, None, True
    if name == 'help':
        print(HELP)
        return round_index, None, False
    if name == 'status':
        if len(parts) > 2 or (len(parts) == 2 and parts[1] not in peer_ids):
            raise ValueError('Usage: status [PEER]')
        for pid in ([parts[1]] if len(parts) == 2 else peer_ids):
            print(f'[{pid}] seats: {cluster.read_state(pid)}')
        return round_index, None, False
    if name == 'history':
        if len(parts) != 2 or parts[1] not in peer_ids:
            raise ValueError('Usage: history PEER')
        print(json.dumps(cluster._call(parts[1], 'read_history'), indent=2,
                         ensure_ascii=False))
        return round_index, None, False
    scripts = {pid: [] for pid in peer_ids}
    if name in ('reserve', 'cancel'):
        if len(parts) != 4 or parts[1] not in peer_ids:
            raise ValueError('Usage: reserve/cancel PEER SEAT CUSTOMER')
        _, origin, seat, customer = parts
        scripts[origin] = [command(uuid.uuid4().hex, name.upper(), seat, customer)]
    elif name == 'race':
        if len(parts) != 4 or len(peer_ids) < 2:
            raise ValueError('Usage: race SEAT CUSTOMER_A CUSTOMER_B')
        _, seat, a, b = parts
        scripts[peer_ids[0]] = [command(uuid.uuid4().hex, 'RESERVE', seat, a)]
        scripts[peer_ids[1]] = [command(uuid.uuid4().hex, 'RESERVE', seat, b)]
    else:
        raise ValueError('Unknown command; enter help')
    with rpc_client('127.0.0.1', cluster.group_port) as rpc:
        members = rpc.list_peers()
    result = cluster.run_round(scripts, members)
    round_index += 1
    print(f'Round {round_index}: FIFO={result["fifo_valid"]}, '
          f'complete={result["complete"]}, replicas_equal={result["states_equal"]}')
    for pid in peer_ids:
        print(f'  Replica {pid}: {result["states"][pid]}')
    report = cluster.output_dir / f'round_{round_index:03}.json'
    report.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding='utf-8')
    return round_index, result, False


def main():
    ap = argparse.ArgumentParser(description='Interactive replicated booking terminal')
    ap.add_argument('--script', type=Path, help='Optional text file with one command per line')
    ap.add_argument('--output-dir', type=Path, default=None)
    ap.add_argument('--drop-data-every', type=int, default=1)
    ap.add_argument('--drop-ack-every', type=int, default=3)
    args = ap.parse_args()
    out = args.output_dir or (ROOT / 'logs' / ('console_' +
        datetime.now().strftime('%Y%m%d_%H%M%S') + '_' + uuid.uuid4().hex[:6]))
    if out.exists() and any(out.iterdir()):
        ap.error(f'Output directory already has files: {out}')
    with TicketCluster(out, SEATS, ('A','B','C'),
                       args.drop_data_every, args.drop_ack_every) as cluster:
        cluster.start()
        print('Ticketing console started with 3 independent SQLite replicas.')
        print(HELP)
        lines = args.script.read_text(encoding='utf-8').splitlines() if args.script else None
        n = 0
        if lines is None:
            while True:
                try:
                    line = input('tickets> ')
                    n, _, done = execute_line(cluster, line, round_index=n)
                    if done:
                        break
                except (ValueError, RuntimeError) as exc:
                    print(f'Error: {exc}')
                except (KeyboardInterrupt, EOFError):
                    print()
                    break
        else:
            for line in lines:
                print(f'tickets> {line}')
                n, _, done = execute_line(cluster, line, round_index=n)
                if done:
                    break
        print(f'Log directory: {out}')


if __name__ == '__main__':
    main()
