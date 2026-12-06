%% @doc ranch 2.x protocol adapter for DL/T 645-2007.
%%
%% One process per connection: the process takes ownership of the socket with
%% `ranch:handshake/1' and then loops in `dlt645_conn', so keep-alive costs no
%% extra process and a dropped peer only takes its own connection down.
-module(dlt645_listener).
-behaviour(ranch_protocol).
-export([start_link/3]).

-spec start_link(ranch:ref(), module(), map()) -> {ok, pid()} | {error, term()}.
start_link(Ref, Transport, Opts) ->
    Pid = spawn_link(fun() -> dlt645_conn:start(Ref, Transport, Opts) end),
    {ok, Pid}.