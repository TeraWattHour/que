defmodule QueTpcProcessorTest do
  require Logger
  require WaitForIt

  use ExUnit.Case
  doctest Que

  @port 5555
  @queue_id "notifications.creation"

  setup_all do
    {:ok, _pid} = Que.QueueManager.start_link(name: Que.QueueManager)

    Que.QueueManager.create_queue(@queue_id)
    assert Enum.member?(Que.QueueManager.list_queues(), @queue_id) == true

    :ok
  end

  test "registers as processor" do
    {:ok, socket} = :gen_tcp.connect(~c"localhost", @port, [:binary, active: false])
    :ok = :gen_tcp.send(socket, <<0x31::8-little>>)
    :ok = :gen_tcp.send(socket, <<byte_size(@queue_id)::64-little>>)
    :ok = :gen_tcp.send(socket, @queue_id)

    WaitForIt.case_wait Que.QueueManager.list_processors(@queue_id), frequency: 500 do
      {:ok, processors} when length(processors) == 1 -> true
    end

    id = UUID.uuid4()
    event = "{\"msg\": \"hello this is an event pls process me\", \"id\": \"#{id}\"}"

    :ok =
      :gen_tcp.send(
        socket,
        <<0x20::8-little, byte_size(@queue_id)::64-little, @queue_id::binary, byte_size(event)::64-little,
          event::binary>>
      )

    Process.sleep(200)

    :ok =
      :gen_tcp.send(
        socket,
        <<0x21::8-little, byte_size(@queue_id)::64-little, @queue_id::binary, id::binary>>
      )

    Process.sleep(200)

    assert Que.QueueManager.idle?(@queue_id) == true
  end
end
