"""Scenarios: independent bookings, FIFO-dependent cancellation, concurrent race."""
from copy import deepcopy

SEATS = [('concert-2026', 'A1'), ('concert-2026', 'A2')]


def command(command_id, op, seat, customer):
    return {'command_id': command_id, 'op': op,
            'event_id': 'concert-2026', 'seat_id': seat, 'customer': customer}


def scenario(name):
    if name == 'independent':
        return {'seats': SEATS, 'rounds': [{
            'A': [command('ind-A', 'RESERVE', 'A1', 'Ana')],
            'B': [command('ind-B', 'RESERVE', 'A2', 'Bruno')],
            'C': [],
        }]}
    if name == 'fifo':
        return {'seats': SEATS, 'rounds': [{
            'A': [command('fifo-1', 'RESERVE', 'A1', 'Ana'),
                  command('fifo-2', 'CANCEL', 'A1', 'Ana')],
            'B': [], 'C': [],
        }]}
    if name == 'conflict':
        return {'seats': SEATS, 'rounds': [{
            'A': [command('race-A', 'RESERVE', 'A1', 'Ana')],
            'B': [command('race-B', 'RESERVE', 'A1', 'Bruno')],
            'C': [],
        }]}
    if name == 'workflow':
        return {'seats': SEATS, 'rounds': [
            {'A': [command('wf-1', 'RESERVE', 'A1', 'Ana')], 'B': [], 'C': []},
            {'A': [], 'B': [command('wf-2', 'CANCEL', 'A1', 'Ana')], 'C': []},
            {'A': [], 'B': [], 'C': [command('wf-3', 'RESERVE', 'A1', 'Carla')]},
        ]}
    raise ValueError(f'Unknown scenario: {name}')


def validate_plan(plan, peer_ids):
    if not isinstance(plan, dict) or not isinstance(plan.get('rounds'), list) or not plan['rounds']:
        raise ValueError('Plan must have a non-empty rounds array')
    seats = plan.get('seats')
    if not isinstance(seats, list) or not seats or len(seats) > 1000:
        raise ValueError('Plan requires seats (event_id, seat_id)')
    normalized_seats = []
    for item in seats:
        if not isinstance(item, (list, tuple)) or len(item) != 2 or any(
            not isinstance(v, str) or not v.strip() for v in item
        ):
            raise ValueError('Invalid seat definition')
        normalized_seats.append(tuple(item))
    if len(set(normalized_seats)) != len(normalized_seats):
        raise ValueError('Repeated seat definition')
    seen_ids = set()
    rounds = []
    for round_commands in plan['rounds']:
        if not isinstance(round_commands, dict) or set(round_commands) != set(peer_ids):
            raise ValueError(f'Each round needs exactly peers {peer_ids}')
        scripts = {}
        for pid in peer_ids:
            commands = round_commands[pid]
            if not isinstance(commands, list) or len(commands) > 1000:
                raise ValueError('Invalid command list')
            scripts[pid] = []
            for cmd in commands:
                from .store import validate_command
                validate_command(cmd)
                if cmd['command_id'] in seen_ids:
                    raise ValueError('command_id repeated in plan')
                seen_ids.add(cmd['command_id'])
                scripts[pid].append(deepcopy(cmd))
        rounds.append(scripts)
    return {'seats': normalized_seats, 'rounds': rounds}
