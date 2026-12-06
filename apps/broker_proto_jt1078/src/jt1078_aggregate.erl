%% @doc JT/T 1078 media-frame aggregation (pure functions).
%%
%% Media bodies are grouped per `{Sim, Channel, PayloadType}' and accumulated
%% in arrival order until the packet marks a frame boundary (the M bit, or an
%% atomic/last subpackage), at which point the whole frame body is emitted as
%% one opaque blob. Video (PT=98) and audio (PT=6) on the same channel use
%% distinct keys, so their bytes never mix.
%%
%% A stream that grows past `max_stream_bytes' before its boundary is emitted
%% immediately and marked `truncated', then accumulation restarts, so a single
%% message (and the buffer) stays bounded. `max_streams' bounds the number of
%% concurrent accumulators a single connection may open.
%%
%% The state carries its own limits under the `limits' key so `new/2' stays a
%% pure function.
-module(jt1078_aggregate).
-export([new/2, add/2, flush/1]).
-export_type([state/0]).

-type state() :: map().
-type blob() :: map().

-spec new(pos_integer(), pos_integer()) -> state().
new(MaxBytes, MaxStreams) ->
    #{limits => {MaxBytes, MaxStreams}, entries => #{}}.

-spec add(jt1078_codec:packet(), state()) ->
          {continue, state()} | {emit, blob(), state()} | {error, term()}.
add(Packet, State0) ->
    #{sim := Sim, channel := Channel, pt := Pt, data_type := DataType,
      sn := Sn, body := Body, subpackage := Sub, m := M} = Packet,
    Key = {Sim, Channel, Pt},
    Entries0 = maps:get(entries, State0),
    case maps:find(Key, Entries0) of
        {ok, Entry0} ->
            append(Key, Packet, Body, Sn, DataType, Sub, M, Entry0, State0);
        error ->
            {_MaxBytes, MaxStreams} = maps:get(limits, State0),
            case map_size(Entries0) >= MaxStreams of
                true -> {error, too_many_streams};
                false ->
                    Entry = #{body => [Body], bytes => byte_size(Body),
                              packets => 1, sn_first => Sn, sn_last => Sn,
                              timestamp => get_ts(Packet),
                              last_iframe_interval => get_li(Packet),
                              last_frame_interval => get_lf(Packet),
                              data_type => DataType, truncated => false},
                    finish(Key, Entry, Sub, M, State0)
            end
    end.

append(Key, Packet, Body, Sn, DataType, Sub, M, Entry0, State0) ->
    Bytes = maps:get(bytes, Entry0) + byte_size(Body),
    Entry = Entry0#{body := [Body | maps:get(body, Entry0)],
                    bytes := Bytes,
                    packets := maps:get(packets, Entry0) + 1,
                    sn_last := Sn,
                    timestamp := first_or(maps:get(timestamp, Entry0),
                                          get_ts(Packet)),
                    last_iframe_interval :=
                        first_or(maps:get(last_iframe_interval, Entry0),
                                 get_li(Packet)),
                    last_frame_interval :=
                        first_or(maps:get(last_frame_interval, Entry0),
                                 get_lf(Packet)),
                    data_type := DataType},
    finish(Key, Entry, Sub, M, State0).

%% Emit at a frame boundary; otherwise emit+truncate past the cap; else keep.
finish(Key, Entry, Sub, M, State0) ->
    {MaxBytes, _} = maps:get(limits, State0),
    Boundary = M =:= true orelse Sub =:= 0 orelse Sub =:= 3,
    Bytes = maps:get(bytes, Entry),
    Entries0 = maps:get(entries, State0),
    case Boundary of
        true ->
            {emit, emit_blob(Key, Entry, true, false),
             State0#{entries := maps:remove(Key, Entries0)}};
        false when Bytes >= MaxBytes ->
            {emit, emit_blob(Key, Entry, false, true),
             State0#{entries := maps:remove(Key, Entries0)}};
        false ->
            {continue, State0#{entries := maps:put(Key, Entry, Entries0)}}
    end.

-spec flush(state()) -> {[blob()], state()}.
flush(State) ->
    Entries = maps:get(entries, State),
    Blobs = [emit_blob(Key, Entry, false, maps:get(truncated, Entry))
             || {Key, Entry} <- maps:to_list(Entries)],
    {Blobs, State#{entries := #{}}}.

emit_blob({Sim, Channel, Pt}, Entry, FrameBoundary, Truncated) ->
    #{body := BodyList, bytes := Bytes, packets := Packets,
      sn_first := SnFirst, sn_last := SnLast, timestamp := Ts,
      last_iframe_interval := LastI, last_frame_interval := LastF,
      data_type := DataType} = Entry,
    #{sim => Sim,
      sim_hex => hex_upper(Sim),
      channel => Channel,
      payload_type => Pt,
      data_type => DataType,
      sn_first => SnFirst,
      sn_last => SnLast,
      packet_count => Packets,
      bytes => Bytes,
      truncated => Truncated,
      frame_boundary => FrameBoundary,
      timestamp => Ts,
      last_iframe_interval => LastI,
      last_frame_interval => LastF,
      body => iolist_to_binary(lists:reverse(BodyList))}.

%% Keep the first non-undefined value; a later packet must not overwrite the
%% frame's shared timestamp/intervals.
first_or(undefined, New) -> New;
first_or(Old, _New) -> Old.

get_ts(Packet) -> maps:get(timestamp, Packet, undefined).
get_li(Packet) -> maps:get(last_iframe_interval, Packet, undefined).
get_lf(Packet) -> maps:get(last_frame_interval, Packet, undefined).

hex_upper(Bin) ->
    iolist_to_binary([io_lib:format("~2.16.0B", [B]) || <<B>> <= Bin]).