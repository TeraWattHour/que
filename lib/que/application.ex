defmodule Que.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      {Que.Queue.Manager, name: Que.Queue.Manager},
      %{
        id: :tcp_server,
        start: {
          :ranch,
          :start_listener,
          [:tcp_server, :ranch_tcp, [{:port, 5555}], Que.Tcp.Handler, []]
        }
      }
    ]

    opts = [strategy: :one_for_one, name: Que.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
