defmodule Que.Queue do
  require Logger

  defstruct [:key, :queue, :processing, :processor_queue, :processors]

  def new(key),
    do: %__MODULE__{key: key, queue: :queue.new(), processing: Map.new(), processor_queue: :queue.new(), processors: []}

  def idle?(%__MODULE__{} = queue), do: Que.Queue.size(queue) == 0
  def size(%__MODULE__{} = queue), do: :queue.len(queue.queue) + length(Map.keys(queue.processing))

  def handle_event(%__MODULE__{} = queue, event) do
    case :queue.len(queue.processor_queue) do
      0 -> enqueue_event(queue, event)
      _ -> dispatch_event(queue, event)
    end
  end

  defp enqueue_event(%__MODULE__{} = queue, event), do: %__MODULE__{queue | queue: :queue.in(event, queue.queue)}

  defp dispatch_event(%__MODULE__{} = queue, event) do
    {{:value, pid}, processor_queue} = :queue.out(queue.processor_queue)
    send(pid, {:process, event})

    %__MODULE__{queue | processor_queue: processor_queue, processing: Map.put(queue.processing, event.id, event)}
  end

  def complete_event(%__MODULE__{} = queue, event_id, processor_pid) do
    case :queue.out(queue.queue) do
      {{:value, next}, updated_queue} ->
        send(processor_pid, {:process, next})

        %__MODULE__{
          queue
          | queue: updated_queue,
            processing: queue.processing |> Map.put(next.id, next) |> Map.delete(event_id)
        }

      _ ->
        %__MODULE__{
          queue
          | processing: Map.delete(queue.processing, event_id),
            processors: [processor_pid | queue.processors],
            processor_queue: :queue.in(processor_pid, queue.processor_queue)
        }
    end
  end

  def register_processor(%__MODULE__{} = queue, processor_pid) do
    if Enum.member?(queue.processors, processor_pid) do
      queue
    else
      %__MODULE__{
        queue
        | processor_queue: :queue.in(processor_pid, queue.processor_queue),
          processors: [processor_pid | queue.processors]
      }
    end
  end

  def get_processors(%__MODULE__{} = queue), do: queue.processors

  def unregister_processor(%__MODULE__{} = queue, processor_pid) do
    %__MODULE__{
      queue
      | processor_queue: :queue.delete(processor_pid, queue.processor_queue),
        processors: Enum.reject(queue.processors, fn pid -> pid == processor_pid end)
    }
  end
end

defmodule Que.Queue.Event do
  defstruct [:id, :origin, :data, :timestamp]

  def from_binary(payload) do
    {:ok, raw} = Jason.decode(payload)
    {:ok, _} = UUID.info(raw["id"])

    %__MODULE__{
      id: raw["id"],
      origin: Map.get(raw, "origin"),
      data: raw["data"],
      timestamp: System.monotonic_time()
    }
  end
end

defmodule Que.Queue.Listener do
  # defstruct :
end
