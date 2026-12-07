%% @doc ranch 2.x protocol adapter for GB/T 32960.
-module(jt32960_listener).
-behaviour(ranch_protocol).
-export([start_link/3]).

-spec start_link(ranch:ref(), module(), map()) -> {ok, pid()} | {error, term()}.
start_link(Ref, Transport, Opts) ->
    Pid = spawn_link(fun() -> jt32960_conn:start(Ref, Transport, Opts) end),
    {ok, Pid}.
