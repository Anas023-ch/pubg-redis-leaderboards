import unittest
from dataset import (
    PlayerAssigner, RowRejected, calculated_score, normalize_mode, parse_row,
    player_id_for, region_for,
)
from redis_logic import leaderboard_key, event_args, event_keys


class DatasetTests(unittest.TestCase):
    def setUp(self):
        self.row = {
            'Id': 'abc123', 'matchId': 'match45', 'matchType': 'squad-fpp',
            'kills': '3', 'damageDealt': '200.5', 'winPlacePerc': '0.8',
        }

    def test_deterministic_players(self):
        self.assertEqual(player_id_for('abc123', 5000), player_id_for('abc123', 5000))
        self.assertTrue(player_id_for('abc123', 5000).startswith('P'))

    def test_score(self):
        self.assertEqual(calculated_score(3, 200, .8), 1200)

    def test_parse(self):
        e = parse_row(self.row, 5000, 1)
        self.assertEqual(e.score, calculated_score(3, 200.5, .8))
        self.assertEqual(e.region, region_for(e.player_id))
        self.assertEqual(e.season, 1)
        self.assertEqual(e.wins, 0)
        keys, params = event_keys(e, 'rate:test'), event_args(e, enforce_active=True, rate_limit=5)
        self.assertEqual(len(keys), 12)
        self.assertEqual(len(params), 13)
        self.assertEqual(params[10], '1')

    def test_invalid_placement(self):
        self.row['winPlacePerc'] = 'nan'
        with self.assertRaises(ValueError):
            parse_row(self.row, 5000, 1)

    def test_leaderboard_naming(self):
        self.assertEqual(leaderboard_key(1, 'mode', 'solo-fpp'), 'lb:season:1:mode:solo-fpp')
        self.assertEqual(leaderboard_key(1, 'alltime'), 'lb:alltime:global')
        with self.assertRaises(ValueError):
            leaderboard_key(1, 'region', region='Mars')
        with self.assertRaises(ValueError):
            leaderboard_key(1, 'mode', 'crashfpp')


class CleaningTests(unittest.TestCase):
    """v2 : nettoyage des données, chaque rejet a un motif."""

    def row(self, **over):
        base = {'Id': 'r1', 'matchId': 'm1', 'matchType': 'squad-fpp', 'kills': '2',
                'damageDealt': '150', 'winPlacePerc': '0.5', 'walkDistance': '800',
                'headshotKills': '0', 'longestKill': '30', 'weaponsAcquired': '3',
                'maxPlace': '28', 'numGroups': '26'}
        base.update(over)
        return base

    def reason(self, row):
        with self.assertRaises(RowRejected) as ctx:
            parse_row(row, 5000, 1)
        return ctx.exception.reason

    def test_modes_grouped(self):
        self.assertEqual(normalize_mode('normal-squad-fpp'), 'squad-fpp')
        self.assertEqual(parse_row(self.row(matchType='normal-duo'), 5000, 1).mode, 'duo')

    def test_event_mode_rejected(self):
        self.assertEqual(self.reason(self.row(matchType='crashfpp')), 'mode_evenementiel')

    def test_unrankable_match(self):
        self.assertEqual(self.reason(self.row(maxPlace='1')), 'match_non_classable')
        self.assertEqual(self.reason(self.row(numGroups='1')), 'match_non_classable')

    def test_suspect_rows(self):
        self.assertEqual(self.reason(self.row(walkDistance='0')), 'suspect_triche')
        self.assertEqual(self.reason(self.row(kills='35')), 'suspect_triche')
        self.assertEqual(self.reason(self.row(kills='12', headshotKills='12')), 'suspect_triche')
        self.assertEqual(self.reason(self.row(longestKill='1500')), 'suspect_triche')

    def test_zero_kills_without_moving_is_kept(self):
        # Un joueur mort tout de suite sans tuer personne n'est pas un tricheur.
        self.assertEqual(parse_row(self.row(kills='0', walkDistance='0'), 5000, 1).kills, 0)

    def test_empty_and_invalid(self):
        self.assertEqual(self.reason(self.row(winPlacePerc='')), 'champ_vide')
        self.assertEqual(self.reason(self.row(winPlacePerc='nan')), 'valeur_invalide')
        self.assertEqual(self.reason(self.row(kills='abc')), 'valeur_invalide')


class PlayerAssignerTests(unittest.TestCase):
    """v2 : un joueur synthétique n'apparaît jamais deux fois dans le même match."""

    def test_unique_within_match(self):
        a = PlayerAssigner(200)
        players = [a.assign(f'row{i}', 'm1') for i in range(150)]
        self.assertEqual(len(players), len(set(players)))
        self.assertGreater(a.reassigned, 0)          # sans correction il y aurait eu des collisions

    def test_same_player_allowed_in_other_matches(self):
        a = PlayerAssigner(5000)
        self.assertEqual(a.assign('rowX', 'm1'), a.assign('rowX', 'm2'))

    def test_deterministic_for_same_order(self):
        rows = [(f'row{i}', f'm{i % 7}') for i in range(500)]
        a, b = PlayerAssigner(300), PlayerAssigner(300)
        self.assertEqual([a.assign(*r) for r in rows], [b.assign(*r) for r in rows])

    def test_match_full(self):
        a = PlayerAssigner(2)
        a.assign('r1', 'm1'); a.assign('r2', 'm1')
        with self.assertRaises(RowRejected) as ctx:
            a.assign('r3', 'm1')
        self.assertEqual(ctx.exception.reason, 'match_plein')

    def test_processed_set_is_per_season(self):
        e = parse_row({'Id': 'a', 'matchId': 'm', 'matchType': 'solo', 'kills': '1',
                       'damageDealt': '10', 'winPlacePerc': '0.3'}, 5000, 3)
        self.assertEqual(event_keys(e, 'rate:x')[0], 'events:processed:season:3')


if __name__ == "__main__":
    unittest.main()
