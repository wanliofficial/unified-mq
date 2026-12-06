%% @doc JT/T 808 (2011/2013/2019) frame codec (pure functions, no process, no IO).
%%
%% Wire layout, on the wire between two 0x7E delimiters:
%%
%%   7E | MsgID(2 BE) | BodyAttr(2 BE) | [Version(1)=0x01 | Phone(10 BCD)]
%%       | Phone(6 BCD) | Seq(2 BE) | [PkgTotal(2 BE) | PkgSeq(2 BE)]
%%       | Body(BodyLen) | CS(1 XOR) | 7E
%%
%% The body is escaped on the wire: 0x7D 0x01 -> 0x7D, 0x7D 0x02 -> 0x7E, so a
%% bare 0x7E only ever appears at the two delimiters. CS is the byte-wise XOR
%% from MsgID through the body, excluding both delimiters and CS itself.
%%
%% BodyAttr: low 11 bits = BodyLen; bit 0x2000 = split (package); bit 0x4000 =
%% version 2019; bit 0x0400 = RSA-encrypted. Phone is 6 BCD bytes (2011/2013)
%% or 10 BCD bytes (2019); it is a terminal identifier, not a secret.
-module(jt808_codec).

-export([escape/1, unescape/1, xor_checksum/1, verify/1,
         parse_attr/1, find_close/1, check_candidate/1, decode/1, encode/1]).

-export_type([packet/0]).

-type packet() :: #{version2019 := boolean(),
                    msg_id := 0..65535,
                    body_attr := binary(),
                    phone := binary(),
                    seq := 0..65535,
                    version => 0..255,
                    rsa := boolean(),
                    has_pkg := boolean(),
                    pkg_total => pos_integer(),
                    pkg_seq => pos_integer(),
                    body := binary(),
                    body_len := non_neg_integer(),
                    checksum := 0..255}.

-define(DELIM, 16#7E).
-define(ESC, 16#7D).

%%%_* Escape -----------------------------------------------------------------

-spec escape(binary()) -> binary().
escape(Bin) -> escape(Bin, <<>>).

escape(<<>>, Acc) -> Acc;
escape(<<?ESC, Rest/binary>>, Acc) -> escape(Rest, <<Acc/binary, ?ESC, 16#01>>);
escape(<<?DELIM, Rest/binary>>, Acc) -> escape(Rest, <<Acc/binary, ?ESC, 16#02>>);
escape(<<B, Rest/binary>>, Acc) -> escape(Rest, <<Acc/binary, B>>).

-spec unescape(binary()) -> binary().
unescape(Bin) -> unescape(Bin, <<>>).

unescape(<<>>, Acc) -> Acc;
unescape(<<?ESC, 16#01, Rest/binary>>, Acc) -> unescape(Rest, <<Acc/binary, ?ESC>>);
unescape(<<?ESC, 16#02, Rest/binary>>, Acc) -> unescape(Rest, <<Acc/binary, ?DELIM>>);
unescape(<<B, Rest/binary>>, Acc) -> unescape(Rest, <<Acc/binary, B>>).

%%%_* Checksum ---------------------------------------------------------------

-spec xor_checksum(binary()) -> 0..255.
xor_checksum(Bin) -> xor_checksum(Bin, 0).

xor_checksum(<<B, Rest/binary>>, Acc) -> xor_checksum(Rest, Acc bxor B);
xor_checksum(<<>>, Acc) -> Acc.

%% @doc The last byte is the checksum; the rest XORs to it.
-spec verify(binary()) -> boolean().
verify(Bin) when byte_size(Bin) >= 1 ->
    Cs = binary:last(Bin),
    Body = binary:part(Bin, 0, byte_size(Bin) - 1),
    xor_checksum(Body) =:= Cs;
verify(_) -> false.

%%%_* Body attribute ---------------------------------------------------------

-spec parse_attr(binary()) -> #{body_len := non_neg_integer(),
                                rsa := boolean(),
                                split := boolean(),
                                is_2019 := boolean()}.
parse_attr(<<Hi:8, Lo:8>>) ->
    #{body_len => ((Hi band 16#03) bsl 8) bor (Lo band 16#FF),
      rsa => (Hi band 16#04) =/= 0,
      split => (Hi band 16#20) =/= 0,
      is_2019 => (Hi band 16#40) =/= 0}.

%% Header length (MsgID..Seq, plus the 4-byte package item when split), not
%% counting CS or the delimiters.
header_len(true, true) -> 21;
header_len(true, false) -> 17;
header_len(false, true) -> 16;
header_len(false, false) -> 12.

%%%_* Candidate validation ---------------------------------------------------

%% @doc Validate one on-wire candidate (7E ... 7E inclusive): unescape, verify
%% the XOR, check the length, parse the structure. Returns the packet or an
%% error atom for the framer to resync on.
-spec check_candidate(binary()) -> {ok, packet()} | {error, term()}.
check_candidate(Bin) when byte_size(Bin) >= 2 ->
    case {binary:first(Bin), binary:last(Bin)} of
        {?DELIM, ?DELIM} ->
            Inner0 = binary:part(Bin, 1, byte_size(Bin) - 2),
            Unescaped = unescape(Inner0),
            case verify(Unescaped) of
                false -> {error, bad_checksum};
                true -> decode_inner(Unescaped)
            end;
        _ -> {error, bad_header}
    end;
check_candidate(_) -> {error, bad_header}.

%%%_* Decode -----------------------------------------------------------------

%% @doc Decode one frame from the front of `Buffer'. Returns `{ok, Packet,
%% Rest}', `more' when the closing delimiter has not arrived, or an error.
-spec decode(binary()) -> {ok, packet(), binary()} | more | {error, term()}.
decode(Buffer) ->
    case Buffer of
        <<?DELIM, _/binary>> ->
            case find_close(Buffer) of
                nomatch -> more;
                {EndRel, _} ->
                    End = EndRel + 1,
                    <<Candidate:End/binary, Rest/binary>> = Buffer,
                    case check_candidate(Candidate) of
                        {ok, Packet} -> {ok, Packet, Rest};
                        {error, _} = E -> E
                    end
            end;
        _ -> {error, bad_header}
    end.

%% Find the closing 7E after the opening one (scope from index 1).
find_close(Buf) ->
    case byte_size(Buf) < 2 of
        true -> nomatch;
        false -> binary:match(Buf, <<?DELIM>>,
                              [{scope, {1, byte_size(Buf) - 1}}])
    end.

decode_inner(<<MsgId:16, Attr:2/binary, Rest0/binary>>) when byte_size(Rest0) >= 3 ->
    AttrMap = parse_attr(Attr),
    #{body_len := L, is_2019 := V, split := Sp, rsa := Rsa} = AttrMap,
    Expected = header_len(V, Sp) + L + 1,
    case byte_size(Rest0) + 4 =:= Expected of
        false -> {error, length_mismatch};
        true -> parse_rest(Rest0, L, V, Sp,
                           #{version2019 => V, msg_id => MsgId, body_attr => Attr,
                             rsa => Rsa, body_len => L})
    end;
decode_inner(_) -> {error, bad_header}.

parse_rest(<<Version:8, Phone:10/binary, Seq:16, Rest1/binary>>, L, true, Sp, Acc) ->
    tail(Rest1, L, Sp, Acc#{version => Version, phone => Phone, seq => Seq});
parse_rest(<<Phone:6/binary, Seq:16, Rest1/binary>>, L, false, Sp, Acc) ->
    tail(Rest1, L, Sp, Acc#{phone => Phone, seq => Seq});
parse_rest(_, _, _, _, _) -> {error, bad_header}.

tail(Rest1, L, true, Acc) ->
    case Rest1 of
        <<PkgTotal:16, PkgSeq:16, Body:L/binary, Cs:8>> ->
            {ok, Acc#{has_pkg => true, pkg_total => PkgTotal, pkg_seq => PkgSeq,
                      body => Body, checksum => Cs}};
        _ -> {error, length_mismatch}
    end;
tail(Rest1, L, false, Acc) ->
    case Rest1 of
        <<Body:L/binary, Cs:8>> ->
            {ok, Acc#{has_pkg => false, body => Body, checksum => Cs}};
        _ -> {error, length_mismatch}
    end.

%%%_* Encode -----------------------------------------------------------------

-spec encode(map()) -> binary().
encode(#{msg_id := MsgId, phone := Phone, seq := Seq, body := Body} = M) ->
    V = maps:get(version2019, M, false),
    Sp = maps:get(has_pkg, M, false),
    L = byte_size(Body),
    Hi = ((L bsr 8) band 16#03) bor flags_hi(V, Sp),
    Attr = <<Hi:8, (L band 16#FF):8>>,
    Ver = case V of true -> <<1:8>>; false -> <<>> end,
    Pkg = case Sp of
              true -> <<(maps:get(pkg_total, M)):16, (maps:get(pkg_seq, M)):16>>;
              false -> <<>>
          end,
    Inner = <<MsgId:16, Attr/binary, Ver/binary, Phone/binary, Seq:16,
              Pkg/binary, Body/binary>>,
    Cs = xor_checksum(Inner),
    <<?DELIM, (escape(<<Inner/binary, Cs:8>>))/binary, ?DELIM>>.

flags_hi(true, true) -> 16#60;
flags_hi(true, false) -> 16#40;
flags_hi(false, true) -> 16#20;
flags_hi(false, false) -> 0.