"""True subprocess+socket+SQLite tests, not a message replay mock."""
import tempfile
import unittest
from pathlib import Path

from run_ticketing import execute
from ticketing.scenarios import scenario


class TicketingIntegration(unittest.TestCase):
    def _run(self, name):
        with tempfile.TemporaryDirectory() as td:
            report = execute(scenario(name), output_dir=Path(td)/name,
                             drop_data_every=1, drop_ack_every=3, timeout=35)
            self.assertTrue(report['all_fifo_valid'])
            self.assertTrue(report['all_complete'])
            self.assertGreater(sum(r['retransmissions'] for r in report['round_results']), 0)
            return report

    def test_independent_bookings_converge(self):
        report = self._run('independent')
        self.assertTrue(report['final_states_equal'])
        self.assertEqual('Ana',report['round_results'][0]['states']['A'][0]['holder'])
        self.assertEqual('Bruno',report['round_results'][0]['states']['B'][1]['holder'])

    def test_concurrent_double_booking_diverges_despite_fifo(self):
        report = self._run('conflict')
        self.assertFalse(report['final_states_equal'])
        self.assertEqual('Ana',report['round_results'][0]['states']['A'][0]['holder'])
        self.assertEqual('Bruno',report['round_results'][0]['states']['B'][0]['holder'])

    def test_reservation_cancellation_preserves_fifo(self):
        report = self._run('fifo')
        self.assertTrue(report['final_states_equal'])
        self.assertIsNone(report['round_results'][0]['states']['C'][0]['holder'])

    def test_multi_round_workflow_persists_replicated_state(self):
        report = self._run('workflow')
        self.assertTrue(report['final_states_equal'])
        self.assertEqual('Carla',report['round_results'][-1]['states']['A'][0]['holder'])


if __name__ == '__main__':
    unittest.main()
