%% @doc ranch 2.x protocol adapter for SL651.
%%
%% One process per connection: the process takes ownership of the socket with
%% `ranch:handshake/1' and then loops in `sl651_conn', so keep-alive costs no
%% extra process and a dropped station only takes its own connection down.
-module(sl651_listener).
-behaviour(ranch_protocol).
-export([start_link/3]).

-spec start_link(ranch:ref(), module(), map()) -> {ok, pid()} | {error, term()}.
start_link(Ref, Transport, Opts) ->
    Pid = spawn_link(fun() -> sl651_conn:start(Ref, Transport, Opts) end),
    {ok, Pid}.