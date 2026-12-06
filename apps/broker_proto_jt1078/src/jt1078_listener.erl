%% @doc ranch 2.x protocol adapter for JT/T 1078 media streams.
%%
%% One process per connection: the process takes ownership of the socket with
%% `ranch:handshake/1' and then loops in `jt1078_conn', so a dropped peer only
%% takes its own connection down.
-module(jt1078_listener).
-behaviour(ranch_protocol).
-export([start_link/3]).

-spec start_link(ranch:ref(), module(), map()) -> {ok, pid()} | {error, term()}.
start_link(Ref, Transport, Opts) ->
    Pid = spawn_link(fun() -> jt1078_conn:start(Ref, Transport, Opts) end),
    {ok, Pid}.