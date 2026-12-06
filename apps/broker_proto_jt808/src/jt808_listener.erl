%% @doc ranch 2.x protocol adapter for JT/T 808.
%%
%% One process per connection: the process takes ownership of the socket with
%% `ranch:handshake/1' and then loops in `jt808_conn', so keep-alive costs no
%% extra process and a dropped peer only takes its own connection down.
-module(jt808_listener).
-behaviour(ranch_protocol).
-export([start_link/3]).

-spec start_link(ranch:ref(), module(), map()) -> {ok, pid()} | {error, term()}.
start_link(Ref, Transport, Opts) ->
    Pid = spawn_link(fun() -> jt808_conn:start(Ref, Transport, Opts) end),
    {ok, Pid}.