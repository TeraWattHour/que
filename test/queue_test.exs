defmodule QueQueueTest do
  use ExUnit.Case
  doctest Que

  setup_all do
    {:ok, _pid} = Que.QueueManager.start_link(name: Que.QueueManager)

    :ok
  end

  test "create queue and register events" do
    :ok = Que.QueueManager.create_queue("notifications.create")
    :ok = Que.QueueManager.register_event("notifications.create", %{foo: "bar"})
    assert Que.QueueManager.size("notifications.create") == {:ok, 1}
    :ok = Que.QueueManager.register_event("notifications.create", %{foo: "bar"})
    :ok = Que.QueueManager.register_event("notifications.create", %{foo: "bar"})
    :ok = Que.QueueManager.register_event("notifications.create", %{foo: "bar"})
    assert Que.QueueManager.size("notifications.create") == {:ok, 4}

    :ok = Que.QueueManager.create_queue("notifications.delete")
    assert Que.QueueManager.size("notifications.delete") == {:ok, 0}
    assert Que.QueueManager.size("notifications.create") == {:ok, 4}
    :ok = Que.QueueManager.register_event("notifications.delete", %{foo: "baz"})
    assert Que.QueueManager.size("notifications.delete") == {:ok, 1}
  end
end
