# Copyright (c) 2026, Evgheni Nemerenco and contributors
# For license information, please see license.txt

from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase

from erpnext_moldova_banking.providers.maib.client import (
	build_statement_request_xml,
	fetch_statement_rows,
	fetch_statement_xml,
	iban_to_maib_account_id,
	iter_statement_period_chunks,
	parse_customer_account_products,
	resolve_statement_product,
	statement_period_days,
)
from erpnext_moldova_banking.providers.maib.statement import parse_statement_xml
from erpnext_moldova_banking.tests.utils import load_fixture


class TestMaibStatementParse(FrappeTestCase):
	def test_parse_swagger_style_statement(self):
		rows = parse_statement_xml(load_fixture("statement_with_txns.xml"))
		self.assertEqual(len(rows), 2)

		credit, debit = rows
		self.assertEqual(credit["deposit"], 1351.28)
		self.assertEqual(credit["withdrawal"], 0)
		self.assertEqual(credit["reference_number"], "123456789")
		self.assertEqual(credit["document_number"], "123456789")
		self.assertEqual(credit["transaction_id"], "987654321")
		self.assertEqual(credit["cp_idno"], "1000000000004")
		self.assertEqual(str(credit["date"]), "2011-02-01")
		self.assertEqual(
			credit["description"],
			"Invoice payment\n"
			"\n"
			"Amount: 1351.28\n"
			"Document Number: 123456789\n"
			"Date Written: 01.02.2011\n"
			"Payer: Payer Company SRL\n"
			"Payer IDNO: 1000000000004\n"
			"Transaction ID: 987654321\n"
			"Currency: MDL\n"
			"Credit/Debit: C",
		)

		self.assertEqual(debit["deposit"], 0)
		self.assertEqual(debit["withdrawal"], 10.0)
		self.assertEqual(debit["reference_number"], "999")
		self.assertEqual(debit["document_number"], "999")
		self.assertEqual(debit["transaction_id"], "111")
		self.assertEqual(debit["cp_idno"], "1000000000005")
		self.assertEqual(
			debit["description"],
			"Outgoing\n"
			"\n"
			"Amount: 10.00\n"
			"Document Number: 999\n"
			"Date Written: 01.02.2011\n"
			"Receiver: X\n"
			"Receiver IDNO: 1000000000005\n"
			"Transaction ID: 111\n"
			"Currency: MDL\n"
			"Credit/Debit: D",
		)

	def test_parse_live_empty_root(self):
		rows = parse_statement_xml(load_fixture("statement_empty_root.xml"))
		self.assertEqual(rows, [])

	def test_parse_pdf_empty_message(self):
		rows = parse_statement_xml(load_fixture("statement_empty_message.xml"))
		self.assertEqual(rows, [])

	def test_parse_schema_empty_transactions(self):
		rows = parse_statement_xml(load_fixture("statement_empty_transactions.xml"))
		self.assertEqual(rows, [])

	def test_parse_blank_transaction_shell_skipped(self):
		xml = """<?xml version="1.0" encoding="UTF-8"?>
		<root><Operational><Account value="1">
		<Currency>MDL</Currency>
		<Date value="20260227">
			<InitialBalance></InitialBalance>
			<FinalBalance></FinalBalance>
			<Transaction>
				<DocumentNumber></DocumentNumber>
				<ContraParty value=""><FiscalCode></FiscalCode></ContraParty>
				<PaymentDestination></PaymentDestination>
				<CreditOrDebit>C</CreditOrDebit>
				<TransactionId></TransactionId>
				<TransactionAmount></TransactionAmount>
			</Transaction>
		</Date>
		</Account></Operational></root>"""
		self.assertEqual(parse_statement_xml(xml), [])

	def test_statement_request_uses_operational_date_unless_omitted(self):
		xml = build_statement_request_xml("22510000001", "20261101", "20261109")
		self.assertIn("<UseActualTransactionDate>N</UseActualTransactionDate>", xml)
		self.assertIn("<ChargeAgreed>Y</ChargeAgreed>", xml)

		actual = build_statement_request_xml(
			"22510000001",
			"20261101",
			"20261109",
			use_actual_transaction_date=None,
		)
		self.assertNotIn("UseActualTransactionDate", actual)

	def test_iban_to_maib_account_id(self):
		self.assertEqual(iban_to_maib_account_id("MD24AG000000022510000001"), "22510000001")
		self.assertEqual(iban_to_maib_account_id("MD24 AG00 0000 0022 5100 00001"), "22510000001")
		self.assertEqual(iban_to_maib_account_id("MD70 AG00 0000 0225 8693 7038"), "22586937038")
		self.assertEqual(iban_to_maib_account_id(""), "")

	def test_parse_card_statement_with_fewer_details(self):
		rows = parse_statement_xml(load_fixture("statement_card_with_txns.xml"))
		self.assertEqual(len(rows), 2)
		purchase, fee = rows
		self.assertEqual(purchase["withdrawal"], 25.40)
		self.assertEqual(purchase["currency"], "USD")
		self.assertEqual(str(purchase["date"]), "2026-11-12")
		self.assertEqual(purchase["transaction_id"], "CARDTXN1")
		self.assertEqual(fee["withdrawal"], 1.0)
		self.assertEqual(str(fee["date"]), "2026-11-13")

	def test_parse_customer_account_products_marks_card_account(self):
		products = parse_customer_account_products(load_fixture("customer_accounts.xml"))
		self.assertEqual(products["22516020091"], "Operational")
		self.assertEqual(products["22586937038"], "Card")

	def test_card_statement_request_uses_card_section(self):
		xml = build_statement_request_xml(
			"22586937038",
			"20261101",
			"20261130",
			product="Card",
			use_actual_transaction_date=None,
		)
		self.assertIn("<Card><Account>22586937038</Account></Card>", xml)
		self.assertNotIn("<Operational>", xml)
		self.assertNotIn("UseActualTransactionDate", xml)

	@patch(
		"erpnext_moldova_banking.providers.maib.client.fetch_customer_account_products",
		return_value={"22516020091": "Operational", "22586937038": "Card"},
	)
	def test_statement_product_comes_from_get_accounts(self, mock_accounts):
		if hasattr(frappe.local, "_maib_statement_products"):
			delattr(frappe.local, "_maib_statement_products")
		self.assertEqual(
			resolve_statement_product("22586937038", "Test Co", refresh=True),
			"Card",
		)
		self.assertEqual(
			resolve_statement_product("22516020091", "Test Co", refresh=True),
			"Operational",
		)
		self.assertEqual(mock_accounts.call_count, 2)

	@patch(
		"erpnext_moldova_banking.providers.maib.client.fetch_customer_account_products",
		return_value={"22516020091": "Operational"},
	)
	def test_statement_product_throws_when_account_is_missing(self, _mock_accounts):
		if hasattr(frappe.local, "_maib_statement_products"):
			delattr(frappe.local, "_maib_statement_products")
		with self.assertRaises(frappe.ValidationError):
			resolve_statement_product("22586937038", "Test Co", refresh=True)

	def test_statement_period_limit_matches_maib_examples(self):
		self.assertEqual(statement_period_days("20260310", "20260410"), 31)
		self.assertEqual(statement_period_days("20260310", "20260411"), 32)
		self.assertEqual(statement_period_days("20260201", "20260304"), 31)

	def test_statement_period_chunks_split_after_31_days(self):
		self.assertEqual(
			list(iter_statement_period_chunks("20260310", "20260410")),
			[("20260310", "20260410")],
		)
		self.assertEqual(
			list(iter_statement_period_chunks("20260310", "20260411")),
			[("20260310", "20260410"), ("20260411", "20260411")],
		)
		self.assertEqual(
			list(iter_statement_period_chunks("20260101", "20260305")),
			[("20260101", "20260201"), ("20260202", "20260305")],
		)

	def test_fetch_statement_xml_rejects_period_over_31_days(self):
		with self.assertRaises(frappe.ValidationError):
			fetch_statement_xml("22510000001", "20260310", "20260411")

	@patch("erpnext_moldova_banking.providers.maib.client.fetch_statement_xml")
	def test_fetch_statement_rows_requests_each_chunk(self, mock_fetch):
		mock_fetch.side_effect = [
			load_fixture("statement_with_txns.xml"),
			load_fixture("statement_empty_root.xml"),
		]
		rows = fetch_statement_rows(
			"22510000001",
			"20260310",
			"20260411",
			company="Test Co",
			product="Operational",
		)
		self.assertEqual(len(rows), 2)
		self.assertEqual(
			[call.args[1:3] for call in mock_fetch.call_args_list],
			[("20260310", "20260410"), ("20260411", "20260411")],
		)
		self.assertEqual(mock_fetch.call_args_list[0].kwargs.get("company"), "Test Co")
		self.assertEqual(mock_fetch.call_args_list[0].kwargs.get("product"), "Operational")

	@patch("erpnext_moldova_banking.providers.maib.client.fetch_statement_xml")
	@patch(
		"erpnext_moldova_banking.providers.maib.client.fetch_customer_account_products",
		return_value={"22586937038": "Card"},
	)
	def test_fetch_statement_rows_requests_card_product(self, mock_accounts, mock_fetch):
		if hasattr(frappe.local, "_maib_statement_products"):
			delattr(frappe.local, "_maib_statement_products")
		mock_fetch.return_value = load_fixture("statement_card_with_txns.xml")
		rows = fetch_statement_rows("22586937038", "20261101", "20261130", company="Test Co")
		self.assertEqual(len(rows), 2)
		mock_accounts.assert_called_once_with("Test Co")
		self.assertEqual(mock_fetch.call_args.kwargs.get("product"), "Card")
		self.assertIsNone(mock_fetch.call_args.kwargs.get("use_actual_transaction_date"))
