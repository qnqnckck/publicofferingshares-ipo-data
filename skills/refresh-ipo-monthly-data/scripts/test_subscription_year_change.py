import unittest
from check_verified_delta import is_subscription_year_transfer


class SubscriptionYearTest(unittest.TestCase):
    def test_migration_requires_matching_year_id_and_official_window(self):
        old = {'id': 'stable', 'subscriptionStart': '2026-12-10'}
        new = {'id': 'stable', 'subscriptionStart': '2027-01-21', 'subscriptionEnd': '2027-01-22'}
        source = 'ipo_competition_data/yearly/2026.json'
        dest = 'ipo_competition_data/yearly/2027.json'
        dates = ('2027-01-21', '2027-01-22')
        self.assertTrue(is_subscription_year_transfer(old, new, source, dest, dates))
        self.assertFalse(is_subscription_year_transfer(old, new, dest, source, dates))
        self.assertFalse(is_subscription_year_transfer(old, new, source, dest, None))
        self.assertFalse(is_subscription_year_transfer(old, {**new, 'id': 'other'}, source, dest, dates))
        self.assertFalse(is_subscription_year_transfer(new, new, dest, dest, dates))
