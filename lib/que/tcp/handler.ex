defmodule Que.Tcp.Handler do
  require Logger

  @behaviour :ranch_protocol

  defstruct [:client_id, :processing_queues, :is_busy, :socket, :transport]

  def start_link(ref, transport, opts) do
    pid = :proc_lib.spawn_link(__MODULE__, :init, [ref, transport, opts])
    {:ok, pid}
  end

  def init(ref, transport, _opts) do
    {:ok, socket} = :ranch.handshake(ref)
    :ok = transport.setopts(socket, [{:active, false}, {:mode, :binary}, {:packet, 0}])

    Logger.info("New connection established: #{inspect(socket)}")

    state = %__MODULE__{
      client_id: 1,
      processing_queues: [],
      is_busy: false,
      socket: socket,
      transport: transport
    }

    # Send welcome message
    transport.send(socket, "Welcome to the TCP server! Type 'quit' to exit.\n")

    # Start the receive loop
    receive_loop(state)
  end

  defp receive_loop(%__MODULE__{} = state) do
    case state.transport.recv(state.socket, 1, 20_000) do
      {:ok, code} ->
        case handle_message(state, code) do
          {:ok, updated} ->
            receive_loop(updated)

          {:error, reason} ->
            Logger.error("Malformed message on #{inspect(state.socket)}: #{inspect(reason)}")
            state.transport.close(state.socket)
        end

      {:error, :timeout} ->
        # Continue loop on timeout
        receive_loop(state)

      {:error, :closed} ->
        Logger.info("Connection closed: #{inspect(state.socket)}")
        :ok

      {:error, reason} ->
        Logger.error("TCP error on #{inspect(state.socket)}: #{inspect(reason)}")
        state.transport.close(state.socket)
        :ok
    end
  end

  @internal_timeout_ms 1_000

  @ping_code 0x10
  @pong_code 0x11
  @dispatch_code 0x20
  @ack_code 0x21
  @register_self_code 0x31

  defp handle_message(%__MODULE__{} = state, code) do
    case code do
      <<@ping_code::8-little>> -> handle_ping(state)
      <<@dispatch_code::8-little>> -> handle_dispatch(state)
      <<@ack_code::8-little>> -> handle_ack(state)
      <<@register_self_code::8-little>> -> handle_register(state)
      <<code::8-little>> -> {:error, "unknown code: #{code}"}
    end
  end

  defp handle_ping(%__MODULE__{} = state) do
    Logger.info("Ping received #{inspect(state.socket)}")
    state.transport.send(state.socket, <<@pong_code::8-little>>)
    {:ok, state}
  end

  defp handle_register(%__MODULE__{} = state) do
    {:ok, <<len_queue_id::64-little>>} = state.transport.recv(state.socket, 8, @internal_timeout_ms)
    {:ok, queue_id} = state.transport.recv(state.socket, len_queue_id, @internal_timeout_ms)

    case Enum.member?(state.processing_queues, queue_id) do
      false ->
        :ok = Que.QueueManager.register_processor(queue_id, self())

        new_state = %__MODULE__{
          client_id: state.client_id,
          is_busy: state.is_busy,
          processing_queues: [queue_id | state.processing_queues],
          socket: state.socket,
          transport: state.transport
        }

        {:ok, new_state}

      true ->
        {:error, :already_processing}
    end
  end

  defp handle_dispatch(%__MODULE__{} = state) do
    {:ok, <<len_queue_id::64-little>>} = state.transport.recv(state.socket, 8, @internal_timeout_ms)
    {:ok, queue_id} = state.transport.recv(state.socket, len_queue_id, @internal_timeout_ms)

    {:ok, <<len_payload::64-little>>} = state.transport.recv(state.socket, 8, @internal_timeout_ms)
    {:ok, payload} = state.transport.recv(state.socket, len_payload, @internal_timeout_ms)

    {:ok, data} = Jason.decode(payload)
    {:ok, _} = UUID.info(data["id"])

    Que.QueueManager.push(queue_id, data)

    {:ok, state}
  end

  def handle_ack(%__MODULE__{} = state) do
    {:ok, <<len_queue_id::64-little>>} = state.transport.recv(state.socket, 8, @internal_timeout_ms)
    {:ok, queue_id} = state.transport.recv(state.socket, len_queue_id, @internal_timeout_ms)

    {:ok, event_id} = state.transport.recv(state.socket, 36, @internal_timeout_ms)

    Que.QueueManager.ack(queue_id, event_id)

    {:ok, %__MODULE__{state | is_busy: false}}
  end

  def send_event(handler_pid, event) do
    send(handler_pid, {:process, event})
  end

  def handle_info({:process, event}, %__MODULE__{} = state) do
    new_state = %__MODULE__{state | is_busy: true}
    {:noreply, new_state}
  end
end
