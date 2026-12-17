%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright © 2021-2026 Broadcom. All Rights Reserved. The term "Broadcom"
%% refers to Broadcom Inc. and/or its subsidiaries.
%%

%% @hidden

-module(khepri_utils).

-include_lib("stdlib/include/assert.hrl").

-export([start_timeout_window/1,
         end_timeout_window/2,
         sleep/2,
         is_ra_server_alive/1,

         get_single_node_props/1,
         node_props_to_payload/2,

         flat_struct_to_tree/1,
         flat_struct_to_tree/2,
         display_tree/1,
         display_tree/2,
         display_tree/3,
         should_process_module/1,
         init_list_of_modules_to_skip/0,
         clear_list_of_modules_to_skip/0,
         format_exception/4,

         copy_sub_binaries/1]).

%% khepri:get_root/1 is unexported when compiled without `-DTEST'.
-dialyzer(no_missing_calls).

-type display_tree() :: #{data => khepri:data(),
                          has_data => boolean(),
                          sproc => horus:horus_fun(),
                          is_sproc => boolean(),
                          payload_version => khepri:payload_version(),
                          child_list_version => khepri:child_list_version(),
                          child_list_length => khepri:child_list_length(),
                          child_names => [khepri_path:node_id()],
                          delete_reason => khepri:delete_reason(),
                          child_nodes => #{khepri_path:node_id() =>
                                           display_tree()}}.

-export_type([display_tree/0]).

-spec start_timeout_window(Timeout) -> Timestamp | none when
      Timeout :: timeout(),
      Timestamp :: integer().

start_timeout_window(infinity) ->
    none;
start_timeout_window(_Timeout) ->
    erlang:monotonic_time().

-spec end_timeout_window(Timeout, Timestamp | none) -> Timeout when
      Timeout :: timeout(),
      Timestamp :: integer().

end_timeout_window(infinity = Timeout, none) ->
    Timeout;
end_timeout_window(Timeout, T0)
  when is_integer(Timeout) andalso is_integer(T0) ->
    T1 = erlang:monotonic_time(),
    TDiff = erlang:convert_time_unit(T1 - T0, native, millisecond),
    Remaining = Timeout - TDiff,
    erlang:max(Remaining, 0).

-spec sleep(Time, Timeout) -> Timeout when
      Time :: non_neg_integer(),
      Timeout :: timeout().

sleep(Time, infinity = Timeout) ->
    timer:sleep(Time),
    Timeout;
sleep(_Time, 0 = Timeout) ->
    Timeout;
sleep(Time, Timeout) when Time =< Timeout ->
    timer:sleep(Time),
    Timeout - Time;
sleep(Time, Timeout) when Time > Timeout ->
    timer:sleep(Timeout),
    0.

-spec is_ra_server_alive(RaServer) -> IsAlive when
      RaServer :: ra:server_id(),
      IsAlive :: boolean().

is_ra_server_alive({RegName, Node}) when Node =:= node() ->
    is_pid(erlang:whereis(RegName)).

get_single_node_props(NodePropsMap) ->
    [NodeProps] = maps:values(NodePropsMap),
    NodeProps.

node_props_to_payload(#{data := Data}, _Default)           -> Data;
node_props_to_payload(#{sproc := StandaloneFun}, _Default) -> StandaloneFun;
node_props_to_payload(_NodeProps, Default)                 -> Default.

-spec flat_struct_to_tree(NodePropsMap) -> DisplayTree when
      NodePropsMap :: khepri:node_props_map(),
      DisplayTree :: display_tree().

flat_struct_to_tree(FlatStruct) ->
    flat_struct_to_tree(FlatStruct, fun(NodeProps) -> NodeProps end).

-spec flat_struct_to_tree(NodePropsMap, MapFun) -> DisplayTree when
      NodePropsMap :: khepri:node_props_map(),
      MapFun :: fun((khepri:node_props()) -> khepri:node_props()),
      DisplayTree :: display_tree().

flat_struct_to_tree(FlatStruct, MapFun) ->
    NodeProps = maps:get([], FlatStruct, #{}),
    Children = maps:fold(
                 fun(Children, Props, Tree) ->
                         flat_struct_to_tree(Children, Props, Tree, MapFun)
                 end,
                 #{},
                 maps:remove([], FlatStruct)),
    NodeProps#{child_nodes => Children}.

flat_struct_to_tree([ChildName | [_ | _] = Path], NodeProps, Tree, MapFun) ->
    Child1 = case Tree of
                 #{ChildName := Child} ->
                     Children = maps:get(child_nodes, Child, #{}),
                     Children1 = flat_struct_to_tree(
                                   Path, NodeProps, Children, MapFun),
                     Child#{child_nodes => Children1};
                 _ ->
                     Children1 = flat_struct_to_tree(
                                   Path, NodeProps, #{}, MapFun),
                     #{child_nodes => Children1}
    end,
    Tree#{ChildName => Child1};
flat_struct_to_tree([ChildName], NodeProps, Tree, MapFun) ->
    case Tree of
        #{ChildName := Child} ->
            ?assertEqual([child_nodes], maps:keys(Child)),
            ?assertNot(maps:is_key(child_nodes, NodeProps)),
            NodeProps1 = maps:merge(NodeProps, Child),
            Tree#{ChildName => MapFun(NodeProps1)};
        _ ->
            Tree#{ChildName => MapFun(NodeProps)}
    end.

-spec display_tree(display_tree()) -> ok.

display_tree(Tree) ->
    display_tree(Tree, "").

display_tree(Tree, Options) when is_map(Options) ->
    display_tree(Tree, "", Options);
display_tree(Tree, Prefix) when is_list(Prefix) ->
    display_tree(Tree, Prefix, #{colors => true,
                                 lines => true}).

display_tree(#{child_nodes := Children}, Prefix, Options) ->
    Keys = lists:sort(
             fun(A, B) ->
                     ABin = ensure_is_binary(A),
                     BBin = ensure_is_binary(B),
                     case ABin == BBin of
                         true  -> A =< B;
                         false -> ABin =< BBin
                     end
             end, maps:keys(Children)),
    display_nodes(Keys, Children, Prefix, Options);
display_tree(_, _, _) ->
    ok.

ensure_is_binary(Key) when is_atom(Key) ->
    list_to_binary(atom_to_list(Key));
ensure_is_binary(Key) when is_binary(Key) ->
    Key.

display_nodes([Key | Rest], Children, Prefix, Options) ->
    IsLast = Rest =:= [],
    display_node_branch(Key, IsLast, Prefix, Options),
    NodeProps = maps:get(Key, Children),
    NewPrefix = Prefix ++ prefix(IsLast, Options),
    DataPrefix = NewPrefix ++ data_prefix(NodeProps, Options),
    case NodeProps of
        #{data := Data} -> display_data(Data, DataPrefix, Options);
        #{sproc := Fun} -> display_data(Fun, DataPrefix, Options);
        _               -> ok
    end,
    display_tree(NodeProps, NewPrefix, Options),
    display_nodes(Rest, Children, Prefix, Options);
display_nodes([], _, _, _) ->
    ok.

display_node_branch(Key, false, Prefix, #{lines := false}) ->
    io:format("~ts+-- ~ts~n", [Prefix, format_key(Key)]);
display_node_branch(Key, true, Prefix, #{lines := false}) ->
    io:format("~ts`-- ~ts~n", [Prefix, format_key(Key)]);
display_node_branch(Key, false, Prefix, _Options) ->
    io:format("~ts├── ~ts~n", [Prefix, format_key(Key)]);
display_node_branch(Key, true, Prefix, _Options) ->
    io:format("~ts╰── ~ts~n", [Prefix, format_key(Key)]).

format_key(Key) ->
    io_lib:format("~0p", [Key]).

display_data(Data, Prefix, Options) ->
    Formatted = format_data(Data, Options),
    Lines = string:split(Formatted, "\n", all),
    case Options of
        #{colors := false} ->
            lists:foreach(
              fun(Line) ->
                      io:format("~ts~ts~n", [Prefix, Line])
              end, Lines);
        _ ->
            lists:foreach(
              fun(Line) ->
                      io:format(
                        "~ts\033[38;5;246m~ts\033[0m~n",
                        [Prefix, Line])
              end, Lines)
    end,
    io:format("~ts~n", [string:trim(Prefix, trailing)]).

prefix(false, #{lines := false}) -> "|   ";
prefix(false, _Options)          -> "│   ";
prefix(true, _Options)           -> "    ".

data_prefix(#{child_nodes := _}, #{lines := false}) -> "| ";
data_prefix(#{child_nodes := _}, _Options)          -> "│ ";
data_prefix(_, #{lines := false})                   -> "  ";
data_prefix(_, _Options)                            -> "  ".

format_data(Data, _Options) ->
    lists:flatten(io_lib:format("Data: ~tp", [Data])).

%% -------------------------------------------------------------------
%% Helpers to standalone function extraction.
%% -------------------------------------------------------------------

-define(PT_MODULES_TO_SKIP, {khepri, skipped_modules_in_code_collection}).

should_process_module(Module) ->
    case horus_utils:should_process_module(Module) of
        true ->
            Modules = persistent_term:get(?PT_MODULES_TO_SKIP),
            not maps:is_key(Module, Modules);
        false ->
            false
    end.

init_list_of_modules_to_skip() ->
    Applications = [mnesia,
                    sasl,
                    ssl,
                    khepri],
    LoadedApps = [App ||
                  {App, _Desc, _Vsn} <- application:loaded_applications()],
    ?assert(lists:member(khepri, LoadedApps)),
    Modules = lists:foldl(
                fun(App, Modules0) ->
                        _ = case lists:member(App, LoadedApps) of
                                true  -> ok;
                                false -> application:load(App)
                            end,
                        Mods = case application:get_key(App, modules) of
                                   {ok, Mods0} -> Mods0;
                                   undefined   -> []
                               end,
                        lists:foldl(
                          fun(Mod, Modules1) ->
                                  Modules1#{Mod => true}
                          end, Modules0, Mods)
                end, #{}, Applications),
    ?assert(maps:is_key(khepri, Modules)),
    persistent_term:put(?PT_MODULES_TO_SKIP, Modules),
    ok.

clear_list_of_modules_to_skip() ->
    _ = persistent_term:erase(?PT_MODULES_TO_SKIP),
    ok.

format_exception(Class, Reason, Stacktrace, Options) ->
    erl_error:format_exception(Class, Reason, Stacktrace, Options).

%% -------------------------------------------------------------------
%% Sub-binaries handling.
%% -------------------------------------------------------------------

-spec copy_sub_binaries(Term) -> Term when
      Term :: term().
%% @doc Copies the sub-binaries found in the given term.
%%
%% A sub-binary larger than 64 bytes keeps a reference to the entire binary
%% it was extracted from. Therefore, if we store such a sub-binary, the
%% parent binary can't be garbage-collected and the memory is never released
%% for the lifetime of the stored term.
%%
%% The term is walked through lists, tuples and maps and each sub-binary is
%% replaced by a copy. Equal sub-binaries share a single copy within this
%% call. Parts of the term which contain no sub-binaries are reused as is.
%% If there are no sub-binaries at all, the term is returned unmodified.

copy_sub_binaries(Term) ->
    copied_or_original(copy_sub_binaries1(Term, #{}), Term).

%% Only return the updated cache when a replacement was made, so scanning
%% unchanged elements doesn't allocate a result tuple for each one.
copy_sub_binaries1(Binary, _Copies)
  when is_binary(Binary) andalso byte_size(Binary) =< 64 ->
    %% Since Erlang/OTP 27, binaries of 64 bytes or less are always heap
    %% binaries, never sub-binaries, even when extracted from a larger
    %% binary. They don't need to be checked.
    %%
    %% Note that with Erlang/OTP 27, `binary:referenced_byte_size/1'
    %% returns the size in bits for these binaries, not in bytes. They
    %% would be considered sub-binaries and copied.
    unchanged;
copy_sub_binaries1(Binary, Copies) when is_binary(Binary) ->
    case binary:referenced_byte_size(Binary) > byte_size(Binary) of
        true ->
            case Copies of
                #{Binary := Copy} ->
                    {copied, Copy, Copies};
                _ ->
                    %% Use the detached copy as the key too, so the cache
                    %% itself doesn't retain the parent binary.
                    Copy = binary:copy(Binary),
                    {copied, Copy, Copies#{Copy => Copy}}
            end;
        false ->
            unchanged
    end;
copy_sub_binaries1([_ | _] = List, Copies) ->
    copy_sub_binaries_in_list(List, List, 0, [], Copies);
copy_sub_binaries1(Tuple, Copies) when is_tuple(Tuple) ->
    copy_sub_binaries_in_tuple(Tuple, tuple_size(Tuple), [], Copies);
copy_sub_binaries1(Map, Copies) when is_map(Map) ->
    maps:fold(
      fun(Key, Value, Ret) ->
              Copies1 = updated_copies(Ret, Copies),
              KeyRet = copy_sub_binaries1(Key, Copies1),
              Copies2 = updated_copies(KeyRet, Copies1),
              ValueRet = copy_sub_binaries1(Value, Copies2),
              case {KeyRet, ValueRet} of
                  {unchanged, unchanged} ->
                      Ret;
                  _ ->
                      Key1 = copied_or_original(KeyRet, Key),
                      Value1 = copied_or_original(ValueRet, Value),
                      %% The key must be removed first: updating the value of
                      %% an existing key can keep the original key (it does
                      %% with small maps), even if the new key is a copy.
                      Map1 = copied_or_original(Ret, Map),
                      Map2 = maps:remove(Key, Map1),
                      Copies3 = updated_copies(ValueRet, Copies2),
                      {copied, Map2#{Key1 => Value1}, Copies3}
              end
      end, unchanged, Map);
copy_sub_binaries1(_Term, _Copies) ->
    unchanged.

%% Count unchanged elements since the last replacement. Only add them to
%% the reversed prefix if another replacement follows. This lets us share
%% the entire unchanged suffix, including an improper tail.
copy_sub_binaries_in_list([Head | Tail], Start, Count, Acc, Copies) ->
    case copy_sub_binaries1(Head, Copies) of
        unchanged ->
            copy_sub_binaries_in_list(Tail, Start, Count + 1, Acc, Copies);
        {copied, Head1, Copies1} ->
            Acc1 = [Head1 | reverse_prefix(Start, Count, Acc)],
            copy_sub_binaries_in_list(Tail, Tail, 0, Acc1, Copies1)
    end;
copy_sub_binaries_in_list(Tail, Start, Count, Acc, Copies) ->
    case copy_sub_binaries1(Tail, Copies) of
        unchanged when Acc =:= [] ->
            unchanged;
        unchanged ->
            {copied, lists:reverse(Acc, Start), Copies};
        {copied, Tail1, Copies1} ->
            Acc1 = reverse_prefix(Start, Count, Acc),
            {copied, lists:reverse(Acc1, Tail1), Copies1}
    end.

reverse_prefix(_List, 0, Acc) ->
    Acc;
reverse_prefix([Head | Tail], Count, Acc) ->
    reverse_prefix(Tail, Count - 1, [Head | Acc]).

%% Scan backwards so we can build the element list in order. Start
%% collecting elements at the first replacement and rebuild just once.
copy_sub_binaries_in_tuple(_Tuple, 0, [], _Copies) ->
    unchanged;
copy_sub_binaries_in_tuple(_Tuple, 0, Acc, Copies) ->
    {copied, list_to_tuple(Acc), Copies};
copy_sub_binaries_in_tuple(Tuple, Index, Acc, Copies) ->
    Element = element(Index, Tuple),
    case copy_sub_binaries1(Element, Copies) of
        unchanged when Acc =:= [] ->
            copy_sub_binaries_in_tuple(Tuple, Index - 1, [], Copies);
        unchanged ->
            copy_sub_binaries_in_tuple(
              Tuple, Index - 1, [Element | Acc], Copies);
        {copied, Element1, Copies1} ->
            Suffix = case Acc of
                         [] ->
                             tuple_suffix(Tuple, tuple_size(Tuple), Index, []);
                         _ ->
                             Acc
                     end,
            copy_sub_binaries_in_tuple(
              Tuple, Index - 1, [Element1 | Suffix], Copies1)
    end.

tuple_suffix(_Tuple, Index, Index, Acc) ->
    Acc;
tuple_suffix(Tuple, Index, Stop, Acc) ->
    tuple_suffix(Tuple, Index - 1, Stop, [element(Index, Tuple) | Acc]).

copied_or_original({copied, Copy, _Copies}, _Original) -> Copy;
copied_or_original(unchanged, Original)                -> Original.

updated_copies({copied, _Copy, Copies}, _Original) -> Copies;
updated_copies(unchanged, Original)                -> Original.
