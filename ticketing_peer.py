"""Ticket application replica: XML-RPC control, real UDP data, local SQLite.

The application has no total-order or distributed commit protocol. A controlled
local-first barrier can reproduce a concurrent double-booking conflict.
"""
import argparse
import json
import socket
import threading
import time

from reliable_multicast import RoundState, MulticastSender, decode_packet, encode_packet
from rpc_utils import ThreadedRPCServer, rpc_client
from ticketing.store import TicketStore


class TicketPeer:
    def __init__(self, args):
        self.args = args
        self.peer_id = args.peer_id
        self.store = TicketStore(args.db, json.loads(args.seats))
        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.bind((args.bind, args.udp_port))
        self.udp.settimeout(0.25)
        self.lock = threading.RLock()
        self.state = None
        self.sender = None
        self.commands = []
        self.worker = None
        self.local_staged = False
        self.closed = threading.Event()
        self.rpc_server = None
        threading.Thread(target=self.udp_loop, daemon=True).start()

    def ping(self):
        return True

    def prepare(self, round_id, members, counts, my_commands):
        if not isinstance(round_id, str) or not round_id or not isinstance(my_commands, list):
            raise ValueError('Invalid preparation arguments')
        if len(my_commands) != counts.get(self.peer_id):
            raise ValueError('Local script does not match count')
        with self.lock:
            if self.state is not None and not (
                self.state.tx_complete and self.state.all_received()
            ):
                raise RuntimeError('Previous round is still active')
            self.state = RoundState(round_id, self.peer_id, members, counts=counts,
                                    on_deliver=self.store.apply)
            self.commands = list(my_commands)
            self.sender = MulticastSender(self.state, self.udp.sendto,
                retry_seconds=self.args.retry_ms / 1000,
                max_attempts=self.args.max_attempts,
                interval_seconds=self.args.interval_ms / 1000,
                commands=self.commands, local_preapplied=True)
            self.local_staged = False
        return True

    def stage_local(self, round_id):
        """Demonstration barrier: locally accept writes before multicast starts.

        Stage-all ensures concurrent A/B reservations can independently commit
        prior to receiving the other's operation. This is deliberate and makes
        the real UDP race demonstrably reproducible, not an ordering solution.
        """
        with self.lock:
            if self.state is None or self.state.round_id != round_id:
                raise ValueError('Wrong round')
            if self.local_staged:
                return True
            for seq, command in enumerate(self.commands):
                self.state.receive_data(self.peer_id, seq, command)
            self.local_staged = True
        return True

    def start_multicast(self, round_id):
        with self.lock:
            if self.state is None or self.state.round_id != round_id:
                raise ValueError('Wrong round')
            if not self.local_staged:
                raise RuntimeError('Local commands not staged')
            if self.state.started:
                return True
            self.state.started = True
            self.worker = threading.Thread(target=self.sender.run, daemon=True)
            self.worker.start()
        return True

    def udp_loop(self):
        while not self.closed.is_set():
            try:
                data, address = self.udp.recvfrom(65507)
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                packet = decode_packet(data)
                with self.lock:
                    state, sender = self.state, self.sender
                if state is None or state.round_id != packet.get('round'):
                    continue
                source_id = packet.get('src')
                if source_id == self.peer_id or source_id not in state.members:
                    continue
                endpoint = state.members[source_id]
                # The demo runs on localhost; also check port against membership.
                if address[1] != endpoint['udp_port']:
                    continue
                kind = packet['type']
                if kind == 'ACK':
                    ack_type = packet.get('ack_type')
                    seq = packet.get('seq')
                    if ack_type not in ('DATA', 'FIN') or not isinstance(seq, int) or isinstance(seq, bool):
                        continue
                    if state.should_drop_first('ACK', source_id, seq, self.args.drop_ack_every):
                        continue
                    sender.handle_ack(source_id, ack_type, seq)
                elif kind == 'DATA':
                    seq = packet.get('seq')
                    if not isinstance(seq, int) or isinstance(seq, bool):
                        continue
                    if state.should_drop_first('DATA', source_id, seq, self.args.drop_data_every):
                        continue
                    if state.receive_data(source_id, seq, packet.get('command')):
                        self._ack(address, state, 'DATA', seq)
                elif kind == 'FIN':
                    if state.receive_fin(source_id, packet.get('count')):
                        self._ack(address, state, 'FIN', -1)
            except (ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
                with self.lock:
                    if self.state is not None:
                        self.state.error = str(exc)
                print(f'[replica {self.peer_id}] invalid delivery: {exc}', flush=True)

    def _ack(self, address, state, kind, seq):
        ack = {'type': 'ACK', 'round': state.round_id, 'src': self.peer_id,
               'ack_type': kind, 'seq': seq}
        self.udp.sendto(encode_packet(ack), address)

    def get_status(self):
        with self.lock:
            state = self.state
            if state is None:
                return {'peer_id': self.peer_id, 'ready': False}
            stats = state.stats()
            stats.update(peer_id=self.peer_id, round=state.round_id,
                         completed=stats['tx_complete'] and stats['rx_complete']
                         and not stats['error'])
            return stats

    def read_state(self):
        return self.store.snapshot()

    def read_log(self):
        with self.lock:
            if self.state is None:
                return []
            with self.state.lock:
                return list(self.state.delivered)

    def read_history(self):
        return self.store.history()

    def shutdown(self):
        self.closed.set()
        if self.rpc_server is not None:
            threading.Thread(target=self.rpc_server.shutdown, daemon=True).start()
        return True

    def serve(self):
        advertise = self.args.advertise_host or self.args.bind
        if advertise == '0.0.0.0':
            raise ValueError('Specify --advertise-host for 0.0.0.0 bind')
        with rpc_client(self.args.group_host, self.args.group_port) as rpc:
            rpc.register_peer(self.peer_id, advertise, self.args.udp_port, self.args.rpc_port)
        print(f'[replica {self.peer_id}] UDP={self.args.udp_port} RPC={self.args.rpc_port} '
              f'db={self.args.db}', flush=True)
        try:
            with ThreadedRPCServer((self.args.bind, self.args.rpc_port), allow_none=True,
                                   logRequests=False) as server:
                self.rpc_server = server
                server.register_instance(self)
                server.serve_forever(poll_interval=0.1)
        finally:
            self.closed.set()
            self.udp.close()
            self.store.close()
            try:
                with rpc_client(self.args.group_host, self.args.group_port) as rpc:
                    rpc.unregister_peer(self.peer_id)
            except Exception:
                pass


def main():
    ap = argparse.ArgumentParser(description='Ticket booking peer - local database + FIFO UDP multicast')
    ap.add_argument('--peer-id', required=True)
    ap.add_argument('--bind', default='127.0.0.1')
    ap.add_argument('--advertise-host')
    ap.add_argument('--rpc-port', type=int, required=True)
    ap.add_argument('--udp-port', type=int, required=True)
    ap.add_argument('--group-host', default='127.0.0.1')
    ap.add_argument('--group-port', type=int, required=True)
    ap.add_argument('--db', required=True)
    ap.add_argument('--seats', required=True, help='JSON array of [event_id,seat_id] pairs')
    ap.add_argument('--retry-ms', type=int, default=100)
    ap.add_argument('--max-attempts', type=int, default=80)
    ap.add_argument('--interval-ms', type=int, default=10)
    ap.add_argument('--drop-data-every', type=int, default=0)
    ap.add_argument('--drop-ack-every', type=int, default=0)
    TicketPeer(ap.parse_args()).serve()


if __name__ == '__main__':
    main()
