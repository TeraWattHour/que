defmodule Que.Queue do
  defstruct [:key, :queue, :processing, :processor_queue, :processors]

  def new(key),
    do: %__MODULE__{key: key, queue: :queue.new(), processing: Map.new(), processor_queue: :queue.new(), processors: []}

  def idle?(%__MODULE__{} = queue), do: :queue.len(queue.queue) == 0 and length(Map.keys(queue.processing)) == 0

  def handle_event(%__MODULE__{} = queue, event) do
    case :queue.len(queue.processor_queue) do
      0 -> enqueue_event(queue, event)
      _ -> dispatch_event(queue, event)
    end
  end

  def complete_event(%__MODULE__{} = queue, event_id) do
    %__MODULE__{queue | processing: Map.delete(queue.processing, event_id)}
  end

  defp enqueue_event(%__MODULE__{} = queue, event) do
    %__MODULE__{queue | queue: :queue.in(event, queue.queue)}
  end

  defp dispatch_event(%__MODULE__{} = queue, event) do
    {{:value, pid}, processor_queue} = :queue.out(queue.processor_queue)
    Que.Tcp.Handler.send_event(pid, event)

    %__MODULE__{queue | processor_queue: processor_queue, processing: Map.put(queue.processing, event["id"], event)}
  end

  def register_processor(%__MODULE__{} = queue, processor_pid) do
    %__MODULE__{
      queue
      | processor_queue: :queue.in(processor_pid, queue.processor_queue),
        processors: [processor_pid | queue.processors]
    }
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
end

defmodule Que.Queue.Listener do
  # defstruct :
end

defmodule Que.QueueManager do
  use GenServer
  require Logger

  alias Que.Queue
  alias Que.Queue.Event

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, %{}, opts)
  end

  def create_queue(pid \\ __MODULE__, queue_key) do
    GenServer.call(pid, {:create_queue, queue_key})
  end

  def register_processor(pid \\ __MODULE__, queue_id, processor_pid) do
    GenServer.call(pid, {:register_processor, queue_id, processor_pid})
  end

  def list_processors(pid \\ __MODULE__, queue_id) do
    GenServer.call(pid, {:list_processors, queue_id})
  end

  def idle?(pid \\ __MODULE__, queue_id), do: GenServer.call(pid, {:idle, queue_id})

  def delete_queue(pid \\ __MODULE__, queue_key) do
    GenServer.call(pid, {:delete_queue, queue_key})
  end

  def push(pid \\ __MODULE__, queue_key, item) do
    GenServer.call(pid, {:push, queue_key, item})
  end

  def ack(pid \\ __MODULE__, queue_id, event_id), do: GenServer.call(pid, {:ack, queue_id, event_id})

  def begin_processing_event(pid \\ __MODULE__, queue_key) do
    GenServer.call(pid, {:dequeue, queue_key})
  end

  def size(pid \\ __MODULE__, queue_key) do
    GenServer.call(pid, {:size, queue_key})
  end

  @doc "Checks if the specified queue is empty"
  def empty?(pid \\ __MODULE__, queue_key) do
    GenServer.call(pid, {:empty?, queue_key})
  end

  def list_queues(pid \\ __MODULE__) do
    GenServer.call(pid, :list_queues)
  end

  @doc "Clears all items from the specified queue"
  def clear(pid \\ __MODULE__, queue_key) do
    GenServer.call(pid, {:clear, queue_key})
  end

  ## GenServer Callbacks

  def init(initial_state), do: {:ok, initial_state}

  def handle_call({:push, queue_id, event}, _from, state) do
    case Map.get(state, queue_id) do
      nil -> {:reply, {:error, :queue_not_found}, state}
      queue -> {:reply, :ok, Map.put(state, queue_id, Queue.handle_event(queue, event))}
    end
  end

  def handle_call({:ack, queue_id, event_id}, _from, state) do
    case Map.get(state, queue_id) do
      nil -> {:reply, {:error, :queue_not_found}, state}
      queue -> {:reply, :ok, Map.put(state, queue_id, Queue.complete_event(queue, event_id))}
    end
  end

  def handle_call({:idle, queue_id}, _from, state) do
    case Map.get(state, queue_id) do
      nil -> {:reply, {:error, :queue_not_found}, state}
      queue -> {:reply, Queue.idle?(queue), state}
    end
  end

  def handle_call({:create_queue, queue_key}, _from, state) do
    case Map.get(state, queue_key) do
      nil -> {:reply, :ok, Map.put(state, queue_key, Queue.new(queue_key))}
      _existing -> {:reply, {:error, :queue_already_exists}, state}
    end
  end

  def handle_call({:register_processor, queue_id, processor_pid}, _from, state) do
    case Map.get(state, queue_id) do
      nil -> {:reply, {:error, :queue_not_found}, state}
      queue -> {:reply, :ok, Map.put(state, queue_id, Queue.register_processor(queue, processor_pid))}
    end
  end

  def handle_call({:list_processors, queue_id}, _from, state) do
    case Map.get(state, queue_id) do
      nil -> {:reply, {:error, :queue_not_found}, state}
      queue -> {:reply, {:ok, Queue.get_processors(queue)}, state}
    end
  end

  def handle_call({:unregister_processor, queue_key, processor_pid}, _from, state) do
    case Map.get(state, queue_key) do
      nil -> {:reply, {:error, :queue_not_found}, state}
      queue -> {:reply, :ok, Map.put(state, queue_key, Queue.unregister_processor(queue, processor_pid))}
    end
  end

  def handle_call(:list_queues, _from, state) do
    {:reply, Map.keys(state), state}
  end
end
