import unittest

from Backend.helper.metadata_matcher import (
    MatchCandidate,
    MatchIntent,
    _same_identity,
    build_title_variants,
    choose_best_candidate,
    enrich_candidate_identity,
    extract_languages_from_title,
    normalize_title,
)


class MetadataMatcherTests(unittest.TestCase):
    def test_patriot_2026_rejects_the_patriot_2000(self):
        intent = MatchIntent(
            raw_title="Patriot",
            clean_title="patriot",
            year=2026,
            media_type="movie",
        )
        decision = choose_best_candidate(intent, [
            MatchCandidate("imdb", "The Patriot", 2000, "movie", imdb_id="tt0187393"),
            MatchCandidate("tmdb", "Patriot", 2026, "movie", imdb_id="tt33412884", tmdb_id=123),
        ])
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.candidate.imdb_id, "tt33412884")

    def test_wrong_year_only_candidate_is_accepted_with_low_confidence(self):
        intent = MatchIntent(
            raw_title="Patriot",
            clean_title="patriot",
            year=2026,
            media_type="movie",
        )
        decision = choose_best_candidate(intent, [
            MatchCandidate("imdb", "The Patriot", 2000, "movie", imdb_id="tt0187393"),
        ])
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.candidate.imdb_id, "tt0187393")
        self.assertEqual(decision.reason, "accepted_low_confidence:metadata_year_mismatch")

    def test_duplicate_imdb_and_tmdb_same_title_is_not_ambiguous(self):
        intent = MatchIntent(
            raw_title="F9 The Fast Saga",
            clean_title="f9 the fast saga",
            year=2021,
            media_type="movie",
        )
        decision = choose_best_candidate(intent, [
            MatchCandidate("imdb", "F9: The Fast Saga", 2021, "movie", imdb_id="tt5433138", tmdb_id=385128),
            MatchCandidate("tmdb", "F9", 2021, "movie", tmdb_id=385128),
        ])
        self.assertTrue(decision.accepted)

    def test_equivalent_provider_candidates_share_missing_external_ids(self):
        selected = MatchCandidate(
            "tmdb",
            "Farzi",
            2023,
            "tv",
            tmdb_id=132117,
        )
        enriched = enrich_candidate_identity(selected, [
            selected,
            MatchCandidate(
                "imdb",
                "Farzi",
                None,
                "tv",
                imdb_id="tt15477488",
            ),
        ])

        self.assertEqual(enriched.imdb_id, "tt15477488")
        self.assertEqual(enriched.tmdb_id, 132117)

    def test_external_ids_are_not_shared_across_conflicting_years(self):
        selected = MatchCandidate("tmdb", "Master", 2021, "movie", tmdb_id=1)
        enriched = enrich_candidate_identity(selected, [
            selected,
            MatchCandidate("imdb", "Master", 1990, "movie", imdb_id="tt0000001"),
        ])

        self.assertIsNone(enriched.imdb_id)
        self.assertEqual(enriched.tmdb_id, 1)

    def test_external_ids_are_not_guessed_for_generic_title_with_missing_year(self):
        selected = MatchCandidate("tmdb", "Master", 2021, "movie", tmdb_id=1)
        enriched = enrich_candidate_identity(selected, [
            selected,
            MatchCandidate("imdb", "Master", None, "movie", imdb_id="tt0000001"),
        ])

        self.assertIsNone(enriched.imdb_id)

    def test_generic_title_without_year_accepts_highest_score(self):
        intent = MatchIntent(
            raw_title="War",
            clean_title="war",
            year=None,
            media_type="movie",
        )
        decision = choose_best_candidate(intent, [
            MatchCandidate("imdb", "War", 2019, "movie", imdb_id="tt7430722"),
        ])
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.candidate.imdb_id, "tt7430722")
        self.assertEqual(decision.reason, "accepted_low_confidence:metadata_generic_title_needs_year")

    def test_normalize_title_removes_release_noise(self):
        self.assertEqual(
            normalize_title("Patriot.2026.Malayalam.1080p.ZEE5.WEB-DL.DD+5.1.H.264-JeRi.mkv"),
            "patriot jeri",
        )

    def test_release_site_prefix_builds_clean_title_variant(self):
        variants = build_title_variants(
            raw_title="www_1TamilMV_cards_Patriot_2026_TRUE_WEB_DL_1080p_AVC.mkv",
            parsed_title="www 1TamilMV cards Patriot",
            year=2026,
        )
        self.assertEqual(variants[0], "patriot")
        self.assertIn("patriot", variants)

    def test_clean_variant_accepts_correct_generic_title(self):
        intent = MatchIntent(
            raw_title="www 1TamilMV cards Patriot",
            clean_title="www 1tamilmv cards patriot",
            year=2026,
            media_type="movie",
            title_variants=["patriot", "www 1tamilmv cards patriot"],
        )
        decision = choose_best_candidate(intent, [
            MatchCandidate("imdb", "The Patriot", 2000, "movie", imdb_id="tt0187393"),
            MatchCandidate("database", "Patriot", 2026, "movie", imdb_id="tt33412884", tmdb_id=1300501),
        ])
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.candidate.imdb_id, "tt33412884")

    def test_generic_exact_title_beats_partial_title_with_same_year(self):
        intent = MatchIntent(
            raw_title="Patriot",
            clean_title="patriot",
            year=2026,
            media_type="movie",
            title_variants=["patriot"],
        )
        decision = choose_best_candidate(intent, [
            MatchCandidate("tmdb", "Patriot", 2026, "movie", tmdb_id=1300501),
            MatchCandidate("tmdb", "Antoni Patek, Patriot and Watchmaker", 2025, "movie", tmdb_id=1600775),
        ])
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.candidate.tmdb_id, 1300501)


    def test_arabic_sequel_number_matches_roman_title(self):
        variants = build_title_variants("Rocky.3.1982.1080p.mkv", "Rocky 3", 1982)
        intent = MatchIntent(
            raw_title="Rocky 3",
            clean_title=variants[0],
            year=1982,
            media_type="movie",
            title_variants=variants,
        )
        decision = choose_best_candidate(intent, [
            MatchCandidate("tmdb", "Rocky III", 1982, "movie", tmdb_id=1371),
            MatchCandidate("tmdb", "Rocky", 1976, "movie", tmdb_id=1366),
            MatchCandidate("tmdb", "Rocky IV", 1985, "movie", tmdb_id=1374),
        ])
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.candidate.tmdb_id, 1371)

    def test_roman_sequel_number_matches_roman_title(self):
        variants = build_title_variants("Rocky.III.1982.1080p.mkv", "Rocky III", 1982)
        intent = MatchIntent(
            raw_title="Rocky III",
            clean_title=variants[0],
            year=1982,
            media_type="movie",
            title_variants=variants,
        )
        decision = choose_best_candidate(intent, [
            MatchCandidate("tmdb", "Rocky III", 1982, "movie", tmdb_id=1371),
            MatchCandidate("tmdb", "Rocky IV", 1985, "movie", tmdb_id=1374),
        ])
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.candidate.tmdb_id, 1371)

    def test_rocky_four_matches_roman_four(self):
        variants = build_title_variants("Rocky.4.1985.1080p.mkv", "Rocky 4", 1985)
        intent = MatchIntent(
            raw_title="Rocky 4",
            clean_title=variants[0],
            year=1985,
            media_type="movie",
            title_variants=variants,
        )
        decision = choose_best_candidate(intent, [
            MatchCandidate("tmdb", "Rocky IV", 1985, "movie", tmdb_id=1374),
            MatchCandidate("tmdb", "Rocky III", 1982, "movie", tmdb_id=1371),
        ])
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.candidate.tmdb_id, 1374)

    def test_part_number_matches_roman_part_title(self):
        variants = build_title_variants("Movie.Part.2.2024.1080p.mkv", "Movie Part 2", 2024)
        self.assertIn("movie part ii", variants)
        self.assertIn("movie ii", variants)
        intent = MatchIntent(
            raw_title="Movie Part 2",
            clean_title=variants[0],
            year=2024,
            media_type="movie",
            title_variants=variants,
        )
        decision = choose_best_candidate(intent, [
            MatchCandidate("tmdb", "Movie Part II", 2024, "movie", tmdb_id=2002),
            MatchCandidate("tmdb", "Movie Part III", 2025, "movie", tmdb_id=2003),
        ])
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.candidate.tmdb_id, 2002)

    def test_chapter_and_volume_build_equivalent_variants(self):
        chapter_variants = build_title_variants("Saga.Chapter.3.2024.mkv", "Saga Chapter 3", 2024)
        volume_variants = build_title_variants("Saga.Vol.2.2024.mkv", "Saga Vol 2", 2024)
        season_variants = build_title_variants("Saga.Season.2.2024.mkv", "Saga Season 2", 2024)
        self.assertIn("saga chapter iii", chapter_variants)
        self.assertIn("saga iii", chapter_variants)
        self.assertIn("saga vol ii", volume_variants)
        self.assertIn("saga ii", volume_variants)
        self.assertIn("saga season ii", season_variants)
        self.assertIn("saga ii", season_variants)

    def test_wrong_sequel_only_candidate_is_accepted_with_low_confidence(self):
        variants = build_title_variants("Rocky.3.1982.1080p.mkv", "Rocky 3", 1982)
        intent = MatchIntent(
            raw_title="Rocky 3",
            clean_title=variants[0],
            year=1982,
            media_type="movie",
            title_variants=variants,
        )
        decision = choose_best_candidate(intent, [
            MatchCandidate("tmdb", "Rocky IV", 1982, "movie", tmdb_id=1374),
        ])
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.candidate.tmdb_id, 1374)
        self.assertEqual(decision.reason, "accepted_low_confidence:metadata_sequel_mismatch")

    def test_no_year_ambiguous_franchise_accepts_highest_score(self):
        variants = build_title_variants("Rocky.3.1080p.mkv", "Rocky 3", None)
        intent = MatchIntent(
            raw_title="Rocky 3",
            clean_title=variants[0],
            year=None,
            media_type="movie",
            title_variants=variants,
        )
        decision = choose_best_candidate(intent, [
            MatchCandidate("tmdb", "Rocky III", 1982, "movie", tmdb_id=1371),
            MatchCandidate("tmdb", "Rocky 3", 2024, "movie", tmdb_id=9999),
        ])
        self.assertTrue(decision.accepted)
        self.assertIsNotNone(decision.candidate)

    def test_same_identity_false_for_distinct_tmdb_ids_with_same_title_and_year(self):
        left = MatchCandidate("tmdb", "The Priest", 2021, "movie", tmdb_id=663143)
        right = MatchCandidate("tmdb", "The Priest", 2021, "movie", tmdb_id=913174)
        self.assertFalse(_same_identity(left, right))

        same = MatchCandidate("tmdb", "The Priest", 2021, "movie", tmdb_id=663143)
        self.assertTrue(_same_identity(left, same))

    def test_enrich_candidate_identity_blocks_cross_year_imdb_donation(self):
        selected = MatchCandidate(
            "tmdb",
            "The Priest",
            2021,
            "movie",
            tmdb_id=663143,
            original_language="ml",
            vote_count=34,
        )
        enriched = enrich_candidate_identity(selected, [
            selected,
            MatchCandidate("imdb", "The Priest", 2020, "movie", imdb_id="tt11912708"),
        ])
        self.assertIsNone(enriched.imdb_id)
        self.assertEqual(enriched.tmdb_id, 663143)

    def test_the_priest_2021_malayalam_selects_663143_over_homonyms_and_2020_short(self):
        filename = "The.Priest.2021.Malayalam.1080p.WEB-DL.mkv"
        langs = extract_languages_from_title(filename)
        self.assertEqual(langs, ["ml"])
        variants = build_title_variants(filename, "The Priest", 2021)
        intent = MatchIntent(
            raw_title="The Priest",
            clean_title=variants[0],
            year=2021,
            media_type="movie",
            title_variants=variants,
            languages=langs,
        )
        candidates = [
            MatchCandidate("tmdb", "The Priest", 2021, "movie", tmdb_id=913174, original_language="ar"),
            MatchCandidate("tmdb", "The Priest", 2021, "movie", tmdb_id=844094, original_language="en"),
            MatchCandidate("imdb", "The Priest", 2020, "movie", imdb_id="tt11912708"),
            MatchCandidate("tmdb", "The Priest", 2021, "movie", tmdb_id=663143, original_language="ml", vote_count=34),
        ]
        decision = choose_best_candidate(intent, candidates)
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.reason, "accepted")
        self.assertIsNotNone(decision.candidate)
        self.assertEqual(decision.candidate.tmdb_id, 663143)
        enriched = enrich_candidate_identity(decision.candidate, candidates)
        self.assertIsNone(enriched.imdb_id)

    def test_homonym_without_language_hint_flags_ambiguous_match(self):
        variants = build_title_variants("The.Priest.2021.1080p.WEB-DL.mkv", "The Priest", 2021)
        intent = MatchIntent(
            raw_title="The Priest",
            clean_title=variants[0],
            year=2021,
            media_type="movie",
            title_variants=variants,
            languages=None,
        )
        decision = choose_best_candidate(intent, [
            MatchCandidate("tmdb", "The Priest", 2021, "movie", tmdb_id=663143),
            MatchCandidate("tmdb", "The Priest", 2021, "movie", tmdb_id=913174),
        ])
        self.assertTrue(decision.accepted)
        self.assertEqual(decision.reason, "accepted_low_confidence:metadata_ambiguous_match")


if __name__ == "__main__":
    unittest.main()
