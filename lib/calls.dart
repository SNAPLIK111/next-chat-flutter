import 'dart:async';
import 'dart:convert';
import 'package:flutter_webrtc/flutter_webrtc.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

class Calls {
  WebSocketChannel? socket;
  RTCPeerConnection? pc;
  MediaStream? stream;
  String? peer;
  Map? offer;
  final pending = <RTCIceCandidate>[];
  bool remote = false;
  final void Function(String) changed;
  final Future<dynamic> Function() iceConfig;
  Calls(this.changed,this.iceConfig);
  Future<void> connect(String base,String token) async {
    await socket?.sink.close();
    final uri=Uri.parse(base);
    final s=WebSocketChannel.connect(uri.replace(scheme:uri.scheme=='https'?'wss':'ws',path:'/ws',queryParameters:{'token':token,'c':'flutter'}));
    socket=s;
    s.stream.listen((raw) async {try {final m=jsonDecode(raw as String);if(m['t']!='sig')return;
      if(m['k']=='offer'){if(peer!=null){s.sink.add(jsonEncode({'t':'sig','to':m['from'],'k':'end'}));return;}peer=m['from'];offer=m;changed('Входящий звонок');}
      else if(m['from']==peer){if(m['k']=='end'){await end(notify:false);}else if(m['k']=='answer'&&pc!=null){await description(m['sdp']);changed('Соединение…');}else if(m['k']=='ice'){final c=m['c'];final candidate=RTCIceCandidate(c['candidate'],c['sdpMid'],c['sdpMLineIndex']);if(remote&&pc!=null){await pc!.addCandidate(candidate);}else{pending.add(candidate);}}}
    }catch(e){await end();changed('Ошибка звонка: $e');}},onError:(Object e){changed('Нет соединения для звонков');},onDone:(){if(socket==s)socket=null;});
    await s.ready; s.sink.add(jsonEncode({'t':'vis','v':true}));
  }
  void signal(String k,[Map<String,dynamic> data=const {}]){socket?.sink.add(jsonEncode({'t':'sig','to':peer,'k':k,...data}));}
  Future<void> prepare() async {final config=await iceConfig();pc=await createPeerConnection(Map<String,dynamic>.from(config));stream=await navigator.mediaDevices.getUserMedia({'audio':true,'video':false});for(final t in stream!.getTracks()){await pc!.addTrack(t,stream!);}pc!.onIceCandidate=(c){if(c.candidate!=null)signal('ice',{'c':c.toMap()});};pc!.onConnectionState=(s){if(s==RTCPeerConnectionState.RTCPeerConnectionStateConnected)changed('Разговор');if(s==RTCPeerConnectionState.RTCPeerConnectionStateFailed)unawaited(end());};}
  Future<void> description(Map s) async {await pc!.setRemoteDescription(RTCSessionDescription(s['sdp'],s['type']));remote=true;for(final c in pending){await pc!.addCandidate(c);}pending.clear();}
  Future<void> start(String id,String chat) async {if(peer!=null)return;if(socket==null){changed('Нет соединения для звонков');return;}peer=id;changed('Исходящий звонок');try{await prepare();final d=await pc!.createOffer();await pc!.setLocalDescription(d);signal('offer',{'cid':chat,'sdp':d.toMap()});}catch(e){await end();changed('Ошибка звонка: $e');}}
  Future<void> accept() async {final m=offer;if(m==null)return;offer=null;changed('Соединение…');try{await prepare();await description(m['sdp']);final d=await pc!.createAnswer();await pc!.setLocalDescription(d);signal('answer',{'sdp':d.toMap()});}catch(e){await end();changed('Ошибка звонка: $e');}}
  Future<void> end({bool notify=true}) async {if(notify&&peer!=null)signal('end');peer=null;offer=null;remote=false;pending.clear();final p=pc;pc=null;final st=stream;stream=null;for(final t in st?.getTracks()??<MediaStreamTrack>[]){await t.stop();}await st?.dispose();await p?.close();await p?.dispose();changed('');}
  Future<void> dispose() async {await end();await socket?.sink.close();socket=null;}
}
