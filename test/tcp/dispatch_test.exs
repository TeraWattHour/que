defmodule QueTpcDispatchTest do
  require Logger
  use ExUnit.Case
  import ExProf.Macro
  doctest Que

  @port 5555
  @queue_id "notifications.creation"

  test "parses queue identifier length" do
    Que.Queue.Manager.create_queue(@queue_id)

    {:ok, socket} = :gen_tcp.connect(~c"localhost", @port, [:binary, active: false])

    Que.Queue.Manager.register_processor(@queue_id)

    ids = 0..1_000_000 |> Enum.map(fn _ -> UUID.uuid4() end)

    for id <- ids do
      Utils.send_event(socket, @queue_id, %{id: id, data: "hello"})
    end

    Process.sleep(500)

    assert Que.Queue.Manager.size(@queue_id) == length(ids)

    {time, _} =
      :timer.tc(fn ->
        for id <- ids do
          Que.Queue.Manager.ack(@queue_id, id)

          receive do
            msg -> msg
          after
            100 ->
              IO.puts("No message received for ACK #{id} #{Que.Queue.Manager.size(@queue_id)}")
          end
        end
      end)

    dbg(time / 1000)

    assert Que.Queue.Manager.size(@queue_id) == 0
  end
end
