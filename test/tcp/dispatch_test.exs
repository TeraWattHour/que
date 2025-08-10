defmodule QueTpcDispatchTest do
  require Logger
  use ExUnit.Case
  doctest Que

  @port 5555

  test "parses queue identifier length" do
    {:ok, socket} = :gen_tcp.connect(~c"localhost", @port, [:binary, active: false])
    :ok = :gen_tcp.send(socket, <<0x20::8-little>>)
    queue_id = "notifications.creation"
    :ok = :gen_tcp.send(socket, <<byte_size(queue_id)::64-little>>)
    :ok = :gen_tcp.send(socket, queue_id)

    body = %{foo: "bar"}
    {:ok, payload} = Jason.encode(body)

    :ok = :gen_tcp.send(socket, <<byte_size(payload)::64-little>>)
    :ok = :gen_tcp.send(socket, payload)
  end
end
