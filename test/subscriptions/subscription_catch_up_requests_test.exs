defmodule EventStore.Subscriptions.SubscriptionCatchUpRequestsTest do
  use EventStore.StorageCase

  alias EventStore.{EventFactory, RecordedEvent, Wait}
  alias EventStore.Subscriptions.SubscriptionFsm
  alias TestEventStore, as: EventStore

  @subscriptions 20
  @appended 100
  @read {SubscriptionFsm, :catch_up_from_stream, 1}

  # Count catch-up reads.
  setup do
    Code.ensure_loaded!(SubscriptionFsm)

    on_exit(fn -> :erlang.trace_pattern(@read, false, [:call_count]) end)
  end

  # A subscription waiting to catch up while events are being appended (e.g. it
  # is slow to read from a busy connection pool) receives a notification for
  # each appended event. Handling each one must not queue another catch-up
  # request, as each request is another read.
  test "subscription waiting to catch up queues at most one catch-up request" do
    :ok = EventStore.append_to_stream("other-stream", 0, EventFactory.create_events(10))

    reply_to = self()

    subscriptions =
      for i <- 1..@subscriptions do
        stream_uuid = "stream-#{i}"
        subscriber = spawn_link(fn -> subscriber(reply_to) end)

        {:ok, subscription} =
          EventStore.subscribe_to_all_streams("subscription-#{i}", subscriber,
            selector: fn %RecordedEvent{stream_uuid: selected} -> selected == stream_uuid end,
            checkpoint_threshold: 100
          )

        assert_receive {:subscribed, ^subscription}

        # Hold the subscription after its first read, while it waits to catch up.
        :ok = :sys.suspend(subscription)

        subscription
      end

    :erlang.trace_pattern(@read, true, [:call_count])

    # Events appended meanwhile are not selected by any subscription.
    for _i <- 1..@appended do
      :ok =
        EventStore.append_to_stream("other-stream", :any_version, EventFactory.create_events(1))
    end

    head = 10 + @appended

    for subscription <- subscriptions do
      Wait.until(5_000, fn -> assert notified?(subscription, head) end)
    end

    Enum.each(subscriptions, &:sys.resume/1)

    max_catch_up_requests = max_catch_up_requests(subscriptions, 0)

    # Each subscription receives an event appended to its own stream once caught up.
    for i <- 1..@subscriptions do
      :ok = EventStore.append_to_stream("stream-#{i}", 0, EventFactory.create_events(1))
    end

    for i <- 1..@subscriptions do
      stream_uuid = "stream-#{i}"
      assert_receive {:events, [%RecordedEvent{stream_uuid: ^stream_uuid}]}, 5_000
    end

    {:call_count, reads} = :erlang.trace_info(@read, :call_count)

    assert max_catch_up_requests <= 1

    # Reads depend on what there is to read, not how many events were appended.
    assert reads <= 5 * @subscriptions,
           "#{reads} catch-up reads for #{@subscriptions} subscriptions"
  end

  defp subscriber(reply_to) do
    receive do
      {:subscribed, subscription} ->
        send(reply_to, {:subscribed, subscription})
        subscriber(reply_to, subscription)
    end
  end

  defp subscriber(reply_to, subscription) do
    receive do
      {:events, events} ->
        :ok = EventStore.ack(subscription, events)
        send(reply_to, {:events, events})
        subscriber(reply_to, subscription)
    end
  end

  # Has the subscription been sent the event?
  defp notified?(subscription, event_number) do
    {:messages, messages} = Process.info(subscription, :messages)

    Enum.any?(messages, fn
      {:events, events} -> Enum.any?(events, &(&1.event_number == event_number))
      _message -> false
    end)
  end

  # The most catch-up requests waiting in any subscription's mailbox, sampled
  # until every mailbox is empty.
  defp max_catch_up_requests(subscriptions, max) do
    queued =
      for subscription <- subscriptions do
        {:messages, messages} = Process.info(subscription, :messages)
        Enum.count(messages, &(&1 == {:"$gen_cast", :catch_up}))
      end

    max = Enum.max([max | queued])

    if Enum.all?(
         subscriptions,
         &(Process.info(&1, :message_queue_len) == {:message_queue_len, 0})
       ) do
      max
    else
      max_catch_up_requests(subscriptions, max)
    end
  end
end
