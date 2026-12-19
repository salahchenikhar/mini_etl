import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from mini_etl.ai_assistant import (
    _client,
    _extract_completion_text,
    chat_about_pipeline,
    collect_pipeline_issues,
    edit_yaml,
    generate_or_edit_yaml,
    generate_yaml,
    test_api_connection as check_api_connection,
)


class AssistantTests(unittest.TestCase):
    def test_extract_completion_text_supports_sdk_json_dict_and_sse(self):
        self.assertEqual(_extract_completion_text("  raw answer  "), "raw answer")
        self.assertEqual(_extract_completion_text(
            '{"choices":[{"message":{"content":"json answer"}}]}'
        ), "json answer")
        self.assertEqual(_extract_completion_text({
            "choices": [{"message": {"content": "dict answer"}}],
        }), "dict answer")
        sse = (
            'data: {"choices":[{"delta":{"content":"stream "}}]}\n'
            'data: {"choices":[{"message":{"content":"answer"}}]}\n'
            'data: [DONE]'
        )
        self.assertEqual(_extract_completion_text(sse), "stream answer")
        sdk_response = SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=[
            SimpleNamespace(type="text", text="block "),
            SimpleNamespace(type="text", text="answer"),
        ]))])
        self.assertEqual(_extract_completion_text(sdk_response), "block answer")

    def test_github_models_client_uses_recommended_accept_header(self):
        with patch("mini_etl.ai_assistant.OpenAI") as openai_client:
            _client("test-key", "https://models.github.ai/inference")
        self.assertEqual(
            openai_client.call_args.kwargs["default_headers"],
            {"Accept": "application/vnd.github+json"},
        )

    def test_static_pipeline_issues_include_stream_columns_and_unused_connections(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "source.csv"
            source.write_text("student_id,score\nS1,10\n", encoding="utf-8")
            pipeline = f'''version: 1
connections:
  unused: {{driver: postgresql, database: sample}}
sources:
  students:
    connector: csv
    path: "{source}"
steps:
  - id: combine
    op: union
    inputs: [students, undefined_stream]
targets:
  result:
    connector: csv
    path: result.csv
    input: combine
    columns: [missing_column]
'''
            issues = collect_pipeline_issues(pipeline)
        self.assertTrue(any("undefined input stream" in issue for issue in issues), issues)
        self.assertTrue(any("missing_column" in issue for issue in issues), issues)
        self.assertTrue(any("unused" in issue and "not referenced" in issue for issue in issues), issues)

    def test_chat_includes_pipeline_validation_and_recent_run_context(self):
        pipeline = "version: 1\nsources:\n  src: {connector: csv, path: input.csv}\n"
        client = Mock()
        client.chat.completions.create.return_value = SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content="The input feeds the output."))]
        )
        with patch("mini_etl.ai_assistant._client", return_value=client):
            answer = chat_about_pipeline(
                [{"role": "user", "content": "Explain this."}],
                pipeline,
                ["Missing column: score"],
                {"metrics": [{"step": "filter", "read": 4, "written": 3, "rejected": 1}],
                 "rejected": [{"reason": "bad score"}]},
                api_key="test-key",
            )
        self.assertEqual(answer, "The input feeds the output.")
        sent = client.chat.completions.create.call_args.kwargs["messages"][0]["content"]
        self.assertIn(pipeline, sent)
        self.assertIn("Missing column: score", sent)
        self.assertIn("bad score", sent)
        self.assertIn("read", sent)
        self.assertIn("read-only", sent.lower())
        self.assertFalse(client.chat.completions.create.call_args.kwargs["stream"])
        for documented_item in (
            "excel", "json", "postgres", "mysql", "csv",
            "select_rename", "pad", "slice", "formula", "cast_date",
            "add_constants", "filter", "clean_string", "union", "deduplicate",
            "concat(value, ...)", "text(value[, format])", "value(value)", "length(value)",
            "source_name", "raw_data", "reason",
        ):
            self.assertIn(documented_item, sent)

    def test_build_system_prompts_include_pipeline_reference(self):
        pipeline = "version: 1\nsources:\n  src: {connector: csv, path: input.csv}\n"
        client = Mock()
        client.chat.completions.create.return_value = SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content=pipeline))]
        )
        with patch("mini_etl.ai_assistant._client", return_value=client):
            generate_yaml("Create a small pipeline", "id, name", api_key="test-key")
            generate_call = client.chat.completions.create.call_args
            generate_prompt = generate_call.kwargs["messages"][0]["content"]
            self.assertIn("Create a small pipeline", generate_call.kwargs["messages"][-1]["content"])
            self.assertFalse(generate_call.kwargs["stream"])
            self.assertNotIn("max_tokens", generate_call.kwargs)
            edit_yaml(pipeline, "Add a filter", api_key="test-key")
            edit_call = client.chat.completions.create.call_args
            edit_prompt = edit_call.kwargs["messages"][0]["content"]
            self.assertIn("Add a filter", edit_call.kwargs["messages"][-1]["content"])
            self.assertFalse(edit_call.kwargs["stream"])
            self.assertNotIn("max_tokens", edit_call.kwargs)

        for system_prompt in (generate_prompt, edit_prompt):
            for documented_item in (
                "excel", "json", "postgres", "mysql", "csv",
                "select_rename", "pad", "slice", "formula", "cast_date",
                "add_constants", "filter", "clean_string", "union", "deduplicate",
                "concat(value, ...)", "text(value[, format])", "value(value)", "length(value)",
                "source_name", "raw_data", "reason",
            ):
                self.assertIn(documented_item, system_prompt)

    def test_chat_sends_actual_question_and_returns_model_text(self):
        question = "Why did the row with score 4 get rejected?"
        assistant_text = "The row failed the configured score filter."
        client = Mock()
        client.chat.completions.create.return_value = SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content=assistant_text))]
        )
        with patch("mini_etl.ai_assistant._client", return_value=client), \
             patch("mini_etl.ai_assistant.test_api_connection") as connection_test:
            answer = chat_about_pipeline(
                [{"role": "user", "content": question}],
                "version: 1\nsources: {}\n",
                api_key="test-key",
            )
        self.assertEqual(answer, assistant_text)
        sent_messages = client.chat.completions.create.call_args.kwargs["messages"]
        self.assertEqual(sent_messages[0]["role"], "system")
        self.assertEqual(sent_messages[-1], {"role": "user", "content": question})
        self.assertNotIn("max_tokens", client.chat.completions.create.call_args.kwargs)
        connection_test.assert_not_called()

    def test_chat_accepts_raw_string_completion(self):
        client = Mock()
        client.chat.completions.create.return_value = "  Plain text answer  "
        with patch("mini_etl.ai_assistant._client", return_value=client):
            answer = chat_about_pipeline(
                [{"role": "user", "content": "Explain this."}],
                "version: 1\nsources: {}\n",
                api_key="test-key",
            )
        self.assertEqual(answer, "Plain text answer")
        self.assertFalse(client.chat.completions.create.call_args.kwargs["stream"])

    def test_generate_yaml_accepts_raw_json_completion(self):
        client = Mock()
        client.chat.completions.create.return_value = json.dumps({
            "choices": [{"message": {"content": "version: 1\nsources:\n  src:\n    connector: csv\n    path: input.csv\n"}}]
        })
        with patch("mini_etl.ai_assistant._client", return_value=client):
            result = generate_yaml("Create a CSV pipeline", api_key="test-key")
        self.assertIn("connector: csv", result)
        self.assertFalse(client.chat.completions.create.call_args.kwargs["stream"])

    def test_api_connection_reports_http_200(self):
        client = Mock()
        client.with_raw_response.chat.completions.create.return_value = SimpleNamespace(
            status_code=200, parse=Mock(return_value=object())
        )
        with patch("mini_etl.ai_assistant._client", return_value=client):
            success, message = check_api_connection("test-key", "http://localhost:11434/v1", "llama3.2")
        self.assertTrue(success)
        self.assertIn("HTTP 200 OK", message)
        client.with_raw_response.chat.completions.create.assert_called_once()

    def test_api_connection_sanitizes_authentication_failure(self):
        failure = RuntimeError("rejected key secret-value")
        failure.status_code = 401
        client = Mock()
        client.with_raw_response.chat.completions.create.side_effect = failure
        with patch("mini_etl.ai_assistant._client", return_value=client):
            success, message = check_api_connection("secret-value", "https://example.invalid/v1", "sample-model")
        self.assertFalse(success)
        self.assertIn("HTTP 401", message)
        self.assertNotIn("secret-value", message)

    def test_generate_or_edit_yaml_forwards_real_build_prompts(self):
        yaml_response = "version: 1\nsources:\n  src:\n    connector: csv\n    path: input.csv\n"
        completion = SimpleNamespace(choices=[SimpleNamespace(
            message=SimpleNamespace(content=yaml_response)
        )])
        client = Mock()
        client.chat.completions.create.side_effect = [completion, completion]
        existing_yaml = "version: 1\nsources:\n  src:\n    connector: csv\n    path: input.csv\n"
        with patch("mini_etl.ai_assistant._client", return_value=client):
            with patch("mini_etl.ai_assistant.test_api_connection") as connection_test:
                generate_or_edit_yaml("Create this pipeline", mode="generate", api_key="test-key")
                generated_call = client.chat.completions.create.call_args_list[0]
                generate_or_edit_yaml(
                    "Add a score filter", existing_yaml=existing_yaml, mode="edit", api_key="test-key"
                )
                edited_call = client.chat.completions.create.call_args_list[1]
                connection_test.assert_not_called()
        self.assertIn("Create this pipeline", generated_call.kwargs["messages"][-1]["content"])
        self.assertIn("Add a score filter", edited_call.kwargs["messages"][-1]["content"])
        self.assertNotIn("ping", generated_call.kwargs["messages"][-1]["content"].lower())
        self.assertFalse(generated_call.kwargs["stream"])
        self.assertFalse(edited_call.kwargs["stream"])
        self.assertNotIn("max_tokens", generated_call.kwargs)
        self.assertNotIn("max_tokens", edited_call.kwargs)
        connection_test.assert_not_called()

    def test_build_entry_point_returns_valid_yaml_and_change_summary(self):
        yaml_result = "version: 1\nsources:\n  src: {connector: csv, path: input.csv}\n"
        with patch("mini_etl.ai_assistant.generate_yaml", return_value=yaml_result):
            result, summary = generate_or_edit_yaml("Create a small pipeline", mode="generate")
        self.assertIn("version: 1", result)
        self.assertIn("1 source", summary)
        self.assertIn("validated", summary)


if __name__ == "__main__":
    unittest.main()
