Feature: HTTP Notification Client

  The notifier library sends HTTP POST requests asynchronously
  and handles spikes without blocking or exhausting resources.

  Background:
    Given a running HTTP test server with 50ms response delay

  Scenario: Send a single notification
    When I send a message "refurbed"
    Then the server should receive exactly 1 request within 500ms
    And the request body should be "refurbed"

  Scenario: Non-blocking behavior when queue is full
    Given a notifier with queue size 2
    When I send 50 messages within 10ms
    Then at least 1 enqueue should fail
    And the total send operation should complete within 20ms

  Scenario: Handle spikes with concurrency
    When I send 100 messages within 20ms
    Then all messages should be processed within 2 seconds
    And at least 2 requests should overlap in execution

  Scenario: Do not process requests serially
    When I send 10 messages within 10ms
    Then the total processing time should be less than 500ms

  Scenario: Handle failures and expose results
    Given the server responds with status 500
    When I send a message "fail"
    Then the result stream should contain at least 1 error within 500ms

  Scenario: Graceful shutdown drains all messages
    When I send 20 messages
    And I shutdown the notifier
    Then all 20 messages should be processed