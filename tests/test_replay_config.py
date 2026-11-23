import pytest
from src.replay_config import stream_year, topic_for


def test_replay_year_and_default_topics(monkeypatch):
    monkeypatch.setenv('TLC_STREAM_YEAR', '2025')
    monkeypatch.delenv('KAFKA_TOPIC_YELLOW', raising=False)
    monkeypatch.setenv('KAFKA_TOPIC_YELLOW_2026', 'old-topic')
    assert stream_year() == 2025
    assert topic_for('yellow', 2025) == 'tlc-yellow-2025'
    assert topic_for('yellow', 2026) == 'old-topic'


def test_explicit_topic_and_invalid_year(monkeypatch):
    monkeypatch.setenv('KAFKA_TOPIC_FHV', 'custom-fhv')
    assert topic_for('fhv', 2024) == 'custom-fhv'
    monkeypatch.setenv('TLC_STREAM_YEAR', '2000')
    with pytest.raises(ValueError):
        stream_year()
