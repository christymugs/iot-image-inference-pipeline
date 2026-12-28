import pytest
from confluent_kafka import KafkaError, KafkaException

from common.kafka import commit


class FailingConsumer:
    def __init__(self, code):
        self.code = code

    def commit(self, **_kwargs):
        raise KafkaException(KafkaError(self.code))


@pytest.mark.parametrize(
    "code",
    [
        KafkaError.ILLEGAL_GENERATION,
        KafkaError.REBALANCE_IN_PROGRESS,
        KafkaError.UNKNOWN_MEMBER_ID,
        KafkaError._ASSIGNMENT_LOST,
    ],
)
def test_a_rebalance_during_commit_does_not_stop_the_worker(code):
    commit(FailingConsumer(code))


def test_other_commit_errors_are_raised():
    with pytest.raises(KafkaException):
        commit(FailingConsumer(KafkaError.GROUP_AUTHORIZATION_FAILED))
