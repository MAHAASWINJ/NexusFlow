import json
import logging

from nexusflow.logs import JsonFormatter


def test_json_lines_keep_the_message_and_the_exception_on_one_line():
    try:
        raise ValueError("line one\nline two")
    except ValueError as exc:
        record = logging.LogRecord("a.b", logging.ERROR, __file__, 1, "failed for %s", ("Zoë",), exc_info=None)
        record.exc_info = (type(exc), exc, exc.__traceback__)
    line = JsonFormatter().format(record)
    entry = json.loads(line)
    assert "\n" not in line
    assert (entry["level"], entry["logger"], entry["message"]) == ("ERROR", "a.b", "failed for Zoë")
    assert "line two" in entry["exception"]
