defmodule Que.Queue.Manager do
  use GenServer
  require Logger

  alias Que.Queue

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, %{}, opts)
  end

  def create_queue(pid \\ __MODULE__, queue_id), do: GenServer.call(pid, {:create_queue, queue_id})
  def list_queues(pid \\ __MODULE__), do: GenServer.call(pid, :list_queues)
  def delete_queue(pid \\ __MODULE__, queue_id), do: GenServer.call(pid, {:delete_queue, queue_id})

  def register_processor(pid \\ __MODULE__, queue_id), do: GenServer.call(pid, {:register_processor, queue_id, self()})

  def list_processors(pid \\ __MODULE__, queue_id), do: GenServer.call(pid, {:list_processors, queue_id})

  def push(pid \\ __MODULE__, queue_id, item), do: GenServer.call(pid, {:push, queue_id, item})

  def ack(pid \\ __MODULE__, queue_id, event_id), do: GenServer.call(pid, {:ack, queue_id, event_id, self()})

  def idle?(pid \\ __MODULE__, queue_id), do: GenServer.call(pid, {:idle, queue_id})

  def size(pid \\ __MODULE__, queue_id), do: GenServer.call(pid, {:size, queue_id})

  @impl true
  def init(initial_state), do: {:ok, initial_state}

  @impl true
  def handle_call({:push, queue_id, event}, _from, state) do
    case Map.get(state, queue_id) do
      nil -> {:reply, {:error, :queue_not_found}, state}
      queue -> {:reply, :ok, Map.put(state, queue_id, Queue.handle_event(queue, event))}
    end
  end

  @impl true
  def handle_call({:ack, queue_id, event_id, processor_pid}, _from, state) do
    case Map.get(state, queue_id) do
      nil -> {:reply, {:error, :queue_not_found}, state}
      queue -> {:reply, :ok, Map.put(state, queue_id, Queue.complete_event(queue, event_id, processor_pid))}
    end
  end

  @impl true
  def handle_call({:idle, queue_id}, _from, state) do
    case Map.get(state, queue_id) do
      nil -> {:reply, {:error, :queue_not_found}, state}
      queue -> {:reply, Queue.idle?(queue), state}
    end
  end

  @impl true
  def handle_call({:size, queue_id}, _from, state) do
    case Map.get(state, queue_id) do
      nil -> {:reply, {:error, :queue_not_found}, state}
      queue -> {:reply, Queue.size(queue), state}
    end
  end

  @impl true
  def handle_call({:create_queue, queue_id}, _from, state) do
    case Map.get(state, queue_id) do
      nil -> {:reply, :ok, Map.put(state, queue_id, Queue.new(queue_id))}
      _existing -> {:reply, {:error, :queue_already_exists}, state}
    end
  end

  @impl true
  def handle_call({:register_processor, queue_id, processor_pid}, _from, state) do
    case Map.get(state, queue_id) do
      nil -> {:reply, {:error, :queue_not_found}, state}
      queue -> {:reply, :ok, Map.put(state, queue_id, Queue.register_processor(queue, processor_pid))}
    end
  end

  @impl true
  def handle_call({:list_processors, queue_id}, _from, state) do
    case Map.get(state, queue_id) do
      nil -> {:reply, {:error, :queue_not_found}, state}
      queue -> {:reply, {:ok, Queue.get_processors(queue)}, state}
    end
  end

  @impl true
  def handle_call({:unregister_processor, queue_id, processor_pid}, _from, state) do
    case Map.get(state, queue_id) do
      nil -> {:reply, {:error, :queue_not_found}, state}
      queue -> {:reply, :ok, Map.put(state, queue_id, Queue.unregister_processor(queue, processor_pid))}
    end
  end

  @impl true
  def handle_call(:list_queues, _from, state), do: {:reply, Map.keys(state), state}
end
