defmodule Que do
  def start do
    Application.start(:tcp_server)
  end

  def stop do
    :ranch.stop_listener(:tcp_server)
    Application.stop(:tcp_server)
  end
end
