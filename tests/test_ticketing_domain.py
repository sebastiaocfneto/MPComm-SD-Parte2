"""Domain/ordering tests for Part 2 application."""
import tempfile
import unittest
from pathlib import Path

from reliable_multicast import RoundState
from ticketing.scenarios import command, scenario, validate_plan
from ticketing.store import TicketStore


class TicketStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = Path(self.temp.name) / 'replica.sqlite3'
        self.store = TicketStore(self.db, [('concert-2026','A1'),('concert-2026','A2')])

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def test_reserve_and_cancel_with_owner_validation(self):
        a = command('01','RESERVE','A1','Ana')
        b = command('02','CANCEL','A1','Bruno')
        c = command('03','CANCEL','A1','Ana')
        self.assertEqual('ACCEPTED', self.store.apply('A',0,a)['status'])
        self.assertEqual('REJECTED', self.store.apply('B',0,b)['status'])
        self.assertEqual('ACCEPTED', self.store.apply('A',1,c)['status'])
        self.assertIsNone(self.store.snapshot()[0]['holder'])

    def test_duplicate_command_does_not_apply_twice(self):
        first = command('duplicate','RESERVE','A1','Ana')
        self.assertEqual(self.store.apply('A',0,first), self.store.apply('A',0,first))
        self.assertEqual(1,len(self.store.history()))
        with self.assertRaises(ValueError):
            self.store.apply('B',0,first)

    def test_order_matters_between_senders(self):
        alice = command('alice','RESERVE','A1','Ana')
        bob = command('bob','RESERVE','A1','Bruno')
        self.store.apply('A',0,alice)
        self.store.apply('B',0,bob)
        self.assertEqual('Ana', self.store.snapshot()[0]['holder'])
        other = TicketStore(Path(self.temp.name)/'other.sqlite3',
                            [('concert-2026','A1')])
        try:
            other.apply('B',0,bob)
            other.apply('A',0,alice)
            self.assertEqual('Bruno', other.snapshot()[0]['holder'])
        finally:
            other.close()

    def test_sqlite_persists_commands_between_process_lifetimes(self):
        self.store.apply('A',0,command('stable','RESERVE','A2','Carla'))
        self.store.close()
        self.store = TicketStore(self.db, [('concert-2026','A1'),('concert-2026','A2')])
        self.assertEqual('Carla', self.store.snapshot()[1]['holder'])
        self.assertEqual(1,len(self.store.history()))

    def test_unknown_seat_rejected_without_crash(self):
        r = self.store.apply('A',0,command('not-found','RESERVE','Z99','Ana'))
        self.assertEqual('UNKNOWN_SEAT',r['reason'])
        self.assertEqual(1,len(self.store.history()))


class DeliveryAndPlanTests(unittest.TestCase):
    def test_payloads_are_delivered_in_fifo_order(self):
        seen = []
        members = [{'id':'A'},{'id':'B'}]
        state = RoundState('r', 'B', members, counts={'A':3,'B':0},
                           on_deliver=lambda sender,seq,payload: seen.append(payload['value']) or {'ok':True})
        self.assertTrue(state.receive_data('A', 2, {'value':2}))
        self.assertEqual([],seen)
        self.assertTrue(state.receive_data('A', 0, {'value':0}))
        self.assertTrue(state.receive_data('A', 1, {'value':1}))
        self.assertEqual([0,1,2],seen)
        self.assertEqual(3,len(state.delivered))
        self.assertTrue(state.receive_data('A', 1, {'value':1}))
        self.assertEqual(3,len(state.delivered))

    def test_invalid_plan_reused_ids_rejected(self):
        plan = scenario('independent')
        plan['rounds'][0]['B'][0]['command_id'] = plan['rounds'][0]['A'][0]['command_id']
        with self.assertRaises(ValueError):
            validate_plan(plan, ('A','B','C'))


if __name__ == '__main__':
    unittest.main()
