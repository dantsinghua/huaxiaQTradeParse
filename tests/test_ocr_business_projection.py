"""只检查工作流返回后的业务正文，不访问本地或远端文件。"""
import copy
import unittest

from huaxia.msg_receiver_service import SessionEngineHub
from huaxia.repo_parser.ocr_projection import complete_ocr_rows


class OcrBusinessProjectionTests(unittest.TestCase):
    @staticmethod
    def project(message, result):
        return SessionEngineHub._effective_ocr_message(message, result)

    def test_placeholder_is_not_evidence_even_if_path_contains_transcript(self):
        for placeholder in ("[/pic/plan7.png]", "[image:plan7]", "[图片]", r"[pic\plan7.png]", "plan7.jpg"):
            with self.subTest(marker=placeholder):
                original = {"message_id": "m", "raw_text": "业务说明 " + placeholder}
                result = {"message_analysis": {"ocr_text_normalized": "plan7"}}
                before = copy.deepcopy((original, result))
                copied = self.project(original, result)
                self.assertEqual(copied["raw_text"], "业务说明\nplan7")
                self.assertEqual(copied["source_raw_text"], original["raw_text"])
                self.assertEqual((original, result), before)

    def test_only_use_current_source_and_never_duplicate_appended_text(self):
        result = {"state": {"sources": {"m": {"ocr_text_normalized": "正文一\n正文二"},
                                         "z": {"transcription": "其他"}}}}
        first = self.project({"message_id": "m", "raw_text": "注释 [/pic/01.png]"}, result)
        self.assertEqual(first["raw_text"], "注释\n正文一\n正文二")
        self.assertEqual(self.project(first, result), first)
        other = {"message_id": "unrelated", "raw_text": "注释"}
        self.assertIs(self.project(other, result), other)

    def test_preserve_empty_original_on_pure_image(self):
        source = {"message_id": "m", "raw_text": "", "source_raw_text": ""}
        result = {"message_analysis": {"transcription": "正文"}}
        copied = self.project(source, result)
        self.assertEqual(copied["source_raw_text"], "")
        self.assertEqual(copied["raw_text"], "正文")

    def test_literal_caption_is_retained_if_image_repeats_it(self):
        source = {"message_id": "m", "raw_text": "说明 [/pic/01.png]"}
        result = {"message_analysis": {"ocr_text_normalized": "说明"}}
        first = self.project(source, result)
        self.assertEqual(first["raw_text"], "说明\n说明")
        self.assertEqual(self.project(first, result), first)

    def test_native_attachment_does_not_swallow_identical_ocr(self):
        for caption in ("说明", "附言\n说明"):
            message = {"message_id": "m", "raw_text": caption, "content_type": "mixed",
                       "attachments": [{"type": "image"}]}
            result = {"message_analysis": {"transcription": "说明"}}
            once = self.project(message, result)
            self.assertEqual(once["raw_text"], caption + "\n说明")
            self.assertEqual(self.project(once, result), once)

    def test_ignored_output_cannot_restore_hidden_image_text(self):
        source = {"message_id": "m", "raw_text": "题注 [/pic/01.png]"}
        for reason in ("MEDIA_CAPTION", "WITHDRAWN_COPY", "MARKET_REVIEW"):
            result = {"message_analysis": {"ignored_reason": reason, "transcription": "正文"}}
            self.assertIs(self.project(source, result), source)
        blocked = {"processing_status": "security_blocked", "ocr_text_normalized": "正文"}
        self.assertIs(self.project(source, blocked), source)


class AuthoritativeOcrRowsTests(unittest.TestCase):
    def setUp(self):
        self.state = {"inquiries": [{"inquiry_id": "i", "fields": {
            "our_account_raw": "计划甲", "counterparty_account_raw": "户乙",
            "counterparty_institution_raw": "户乙"}}], "deals": [], "money_price_memory": {"v": 9}}
        self.own = {"role_code": "our_account", "entity_type": "plan", "code": "X1", "raw_mention": "计划甲"}
        self.es = {"slots": {"our_account": self.own,
                            "counterparty_institution": {"entity_type": "institution", "raw_mention": "户乙",
                                                          "code": "ORG2"}}}
        self.result = {"state": copy.deepcopy(self.state), "business_rows": [], "money_rows": [],
                       "money_row_links": [], "deal_results": [], "review_flags": [{"code": "KEEP"}]}

    def test_empty_rows_stay_empty_and_business_state_unchanged(self):
        snapshot = copy.deepcopy(self.result)
        complete_ocr_rows(self.result, self.es)
        self.assertEqual(self.result, snapshot)

    def test_only_same_target_clear_slot_has_a_code(self):
        row = {"inquiry_id": "i", "our_account": "计划甲", "counterparty_name": "户乙",
               "counterparty_code": "", "my_extra": "unchanged", "intent": "workflow"}
        self.result.update(business_rows=[dict(row), dict(row, our_account="计划乙"),
                                         dict(row, our_account_code="old"), dict(row, inquiry_id="other")],
                           money_rows=[{"extension": 8}], money_row_links=[{"inquiry_id": "i", "x": 1}])
        snapshot = copy.deepcopy(self.result)
        snapshot["business_rows"][0]["our_account_code"] = "X1"
        for _ in range(2):
            complete_ocr_rows(self.result, self.es)
            self.assertEqual(self.result, snapshot)

    def test_verified_collateral_updates_only_linked_identity(self):
        row = {"bond_name": "25联测01", "bond_code": "", "extension": "original"}
        self.result.update(collateral_results=[{"record_id": "col", "bond_items": [
            {"bond_name_raw": "25联测01"}, {"bond_name_raw": "25联测02"}]}],
            money_rows=[dict(row), dict(row), dict(row, bond_code="251116.IB")],
            money_row_links=[{"collateral_id": "col"}, {"collateral_id": "different"}, {"collateral_id": "col"}])
        self.es["bond_lookup"] = {"25联测01": {"code": "251115.IB", "short_name": "25联测01",
                                             "entity_type": "bond"}}
        expected = copy.deepcopy(self.result)
        expected["money_rows"][0]["bond_code"] = "251115.IB"
        complete_ocr_rows(self.result, self.es)
        self.assertEqual(self.result, expected)
