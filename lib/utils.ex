defmodule Utils do
  def send_event(socket, queue_id, event) do
    {:ok, payload} = Jason.encode(event)

    :ok = :gen_tcp.send(socket, <<0x20::8-little, byte_size(queue_id)::64-little, queue_id::binary>>)
    :ok = :gen_tcp.send(socket, <<byte_size(payload)::64-little, payload::binary>>)
  end

  def send_ack(socket, queue_id, event_id) do
    :ok = :gen_tcp.send(socket, <<0x21::8-little, byte_size(queue_id)::64-little, queue_id::binary>>)
    :ok = :gen_tcp.send(socket, <<event_id::binary>>)
  end

  def register_as_processor(socket, queue_id) do
    :ok = :gen_tcp.send(socket, <<0x31::8-little, byte_size(queue_id)::64-little, queue_id::binary>>)
  end
end
