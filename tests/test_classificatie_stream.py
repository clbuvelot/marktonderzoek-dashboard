"""Test de echte SDK-streamverwerking zonder externe of betaalde API-aanroepen."""
import json
import unittest
from unittest.mock import patch

import anthropic
import httpx

import classify
import teamclassificatie
import update


class ClassificatieStreamTests(unittest.TestCase):
    def antwoord(self):
        return {
            "index": 0,
            "thema": "Zorg",
            "methodiek": "Mixed methods",
            "methodiek_kwantitatief": False,
            "teams_toelichting": "Er is onvoldoende informatie voor aansluiting.",
            "opdrachtprofiel": {"vraag": "Onderzoek uitvoeren", "object": "Zorg", "producten": []},
            "teams_afwegingen": [
                {"team": naam, "oordeel": "onduidelijk", "reden": "Onvoldoende informatie", "bewijs": ""}
                for naam in teamclassificatie.teamnamen()
            ],
            "units_afwegingen": [
                {"unit": naam, "oordeel": "onduidelijk", "reden": "Onvoldoende informatie", "bewijs": ""}
                for naam in teamclassificatie.unitnamen()
            ],
        }

    def stream_response(self, tekst, stop_reason):
        events = [
            {"type": "message_start", "message": {
                "id": "msg_test", "type": "message", "role": "assistant", "model": classify.MODEL,
                "content": [], "stop_reason": None, "stop_sequence": None,
                "usage": {"input_tokens": 10, "output_tokens": 0},
            }},
            {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
        ]
        # JSON komt in losse stukken binnen en mag pas na afloop worden verwerkt.
        midden = len(tekst) // 2
        for deel in (tekst[:midden], tekst[midden:]):
            events.append({"type": "content_block_delta", "index": 0,
                           "delta": {"type": "text_delta", "text": deel}})
        events.append({"type": "content_block_stop", "index": 0})
        if stop_reason is not None:
            events.extend([
                {"type": "message_delta", "delta": {"stop_reason": stop_reason, "stop_sequence": None},
                 "usage": {"output_tokens": 100}},
                {"type": "message_stop"},
            ])
        body = "".join(f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events)
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, text=body)

    def run_batch(self, tekst, stop_reason="end_turn"):
        def transport(request):
            body = json.loads(request.content)
            self.assertTrue(body["stream"])
            self.assertEqual(body["max_tokens"], 30000)
            return self.stream_response(tekst, stop_reason)

        with anthropic.AnthropicFoundry(
            resource="test", api_key="test-key",
            http_client=httpx.Client(transport=httpx.MockTransport(transport)),
        ) as client, patch.object(classify, "bouw_classificatieprompt", return_value="test"):
            return classify.classificeer_batch(client, [{"id": "stream-test", "titel": "Zorgonderzoek"}], 1)

    def test_stream_levert_volledige_gevalideerde_classificatie(self):
        resultaat = self.run_batch(json.dumps([self.antwoord()]))
        self.assertEqual(len(resultaat), 1)
        self.assertEqual(resultaat[0]["index"], 0)
        self.assertEqual(resultaat[0]["thema"], "Zorg")
        self.assertEqual(resultaat[0]["teams_status"], "onduidelijk")

    def test_onvolledige_stream_wordt_geweigerd_ook_bij_geldige_json(self):
        for stop_reason in ("max_tokens", None):
            with self.subTest(stop_reason=stop_reason), self.assertRaisesRegex(ValueError, "Onvolledige classificatie"):
                self.run_batch(json.dumps([self.antwoord()]), stop_reason)

    def test_ongeldige_stream_json_wordt_geweigerd(self):
        with self.assertRaisesRegex(RuntimeError, "ongeldige classificatie-JSON"):
            self.run_batch("geen JSON")

    def test_classificatiefout_behoudt_dataset_en_laatste_broncontrole(self):
        with (patch("sys.argv", ["update.py"]),
              patch.object(update, "laad_staat", return_value={"laatste_update": "2026-11-14T12:55:38Z"}),
              patch.object(update, "laad_dataset", return_value=[]),
              patch.object(update, "fetch_nieuwe_uitvragen", return_value={"1": {"id": "1"}}),
              patch.object(update, "fetch_gunningen", return_value={}),
              patch.object(update, "verwerk_nieuw", side_effect=ValueError("Onvolledige classificatie")),
              patch.object(update, "sla_staat_op") as staat,
              patch.object(update, "sla_dataset_op") as dataset):
            with self.assertRaises(ValueError):
                update.main()
            staat.assert_not_called()
            dataset.assert_not_called()


if __name__ == "__main__":
    unittest.main()
