"""Amazon SQS with boto3: delete after persisting, the visibility timeout is the lease.

The message id is the `id` in the body, else the attribute `message-id`, else SQS's `MessageId`. The application
replaces the client, the queue URL and the dead-letter sink (for example `send_message` to another queue), and calls
`poll` in a loop. Give the queue a redrive policy too: it catches messages that only ever fail. SQS limits the size
of a message, so larger objects travel as a `reference`. `visibility_seconds` has to cover the longest write.
"""

from typing import Any

from ingress.handler import Ingress, Outcome


def poll(
    sqs: Any,
    queue_url: str,
    ingress: Ingress,
    *,
    source: str,
    visibility_seconds: int = 300,
    wait_seconds: int = 20,
    retry_seconds: int = 30,
) -> Outcome | None:
    """One message at a time, so that no timeout runs while a message waits behind another."""
    answer = sqs.receive_message(
        QueueUrl=queue_url,
        MaxNumberOfMessages=1,
        WaitTimeSeconds=wait_seconds,
        VisibilityTimeout=visibility_seconds,
        MessageAttributeNames=["message-id"],
    )
    for message in answer.get("Messages", []):
        attribute = message.get("MessageAttributes", {}).get("message-id", {})
        message_id = attribute.get("StringValue") or message["MessageId"]
        outcome = ingress.receive(source, message["Body"].encode(), message_id)
        handle = message["ReceiptHandle"]
        if outcome is Outcome.RETRY:
            sqs.change_message_visibility(QueueUrl=queue_url, ReceiptHandle=handle, VisibilityTimeout=retry_seconds)
        else:
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=handle)
        return outcome
    return None
