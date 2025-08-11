defmodule QueQueueTest do
  use ExUnit.Case
  doctest Que

  @queue_id "notifications.delete"

  setup do
    Que.Queue.Manager.init(Map.new())
  end

  test "create queue and register events" do
    :ok = Que.Queue.Manager.create_queue("notifications.create")
    :ok = Que.Queue.Manager.push("notifications.create", %{foo: "bar"})
    assert Que.Queue.Manager.size("notifications.create") == 1
    :ok = Que.Queue.Manager.push("notifications.create", %{foo: "bar"})
    :ok = Que.Queue.Manager.push("notifications.create", %{foo: "bar"})
    :ok = Que.Queue.Manager.push("notifications.create", %{foo: "bar"})
    assert Que.Queue.Manager.size("notifications.create") == 4

    :ok = Que.Queue.Manager.create_queue("notifications.delete")
    assert Que.Queue.Manager.size("notifications.delete") == 0
    assert Que.Queue.Manager.size("notifications.create") == 4
    :ok = Que.Queue.Manager.push("notifications.delete", %{foo: "baz"})
    assert Que.Queue.Manager.size("notifications.delete") == 1

    for _ <- 0..50000 do
      :ok = Que.Queue.Manager.push("notifications.delete", %{foo: "baz"})
    end

    assert Que.Queue.Manager.size("notifications.delete") == 50002
  end

  test "create multiple queues" do
    ids = 0..1000 |> Enum.to_list()

    for id <- ids do
      :ok = Que.Queue.Manager.create_queue("notifications.create.#{id}")
    end

    assert length(Que.Queue.Manager.list_queues()) == length(ids)

    for id <- ids do
      {:error, :queue_already_exists} = Que.Queue.Manager.create_queue("notifications.create.#{id}")
    end

    assert length(Que.Queue.Manager.list_queues()) == length(ids)
  end
end
