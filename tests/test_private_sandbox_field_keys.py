import ast
import unittest

from scripts.build_workflow import compact_sandbox_field_keys


class InlineKeys(unittest.TestCase):
    def test_application_constants_do_not_precede_sandbox_initialization(self):
        from scripts.build_workflow import inject_sandbox_marker
        body="def main(row):\n    return ["+"row.get('amount_wan'),"*30+"]\n"
        source=inject_sandbox_marker("from __future__ import annotations\n"+body)
        preamble=source[:source.index("def main")]
        self.assertTrue(compact_sandbox_field_keys(source).startswith(preamble+'K0='))

    def test_long_field_references_roundtrip_without_renaming_definitions(self):
        source = (
            "from __future__ import annotations\n_DIFY_SANDBOX = True\n"
            "def main(row, K0=0):\n"
            "    mark='counterparty_institution_raw'\n"
            "    raw=f\"{row['counterparty_institution_raw']}\"\n"
            "    return [mark,raw,K0," + "row['counterparty_institution_raw'],row.get('amount_wan')," * 120 + "]\n"
        )
        short=compact_sandbox_field_keys(source)
        self.assertLess(len(short),len(source)-1500)
        ast.parse(short,feature_version=(3,8))
        self.assertIn("mark='counterparty_institution_raw'",short)
        self.assertIn("def main(row, K0=0):",short)
        self.assertIn("raw=f\"{row['counterparty_institution_raw']}\"",short)
        self.assertEqual(short,compact_sandbox_field_keys(short))
        observed=[]
        for code in (source,short):
            env={}
            exec(compile(code,'<field-test>','exec'),env)
            observed.append(env['main']({'amount_wan':3500,'counterparty_institution_raw':'示例机构'},K0=7))
        self.assertEqual(observed[0],observed[1])

    def test_short_sources_and_non_dictionary_strings_are_unchanged(self):
        code = "def main():\n    return 'counterparty_institution_raw'\n"
        self.assertEqual(compact_sandbox_field_keys(code), code)
