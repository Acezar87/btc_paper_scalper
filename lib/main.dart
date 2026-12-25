import 'dart:async';
import 'dart:convert';
import 'dart:math';
import 'package:flutter/material.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

void main() => runApp(const PaperScalperApp());

class PaperScalperApp extends StatelessWidget {
  const PaperScalperApp({super.key});
  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      debugShowCheckedModeBanner: false,
      theme: ThemeData.dark().copyWith(
        scaffoldBackgroundColor: const Color(0xFF0B0E14),
        colorScheme: const ColorScheme.dark(
          primary: Color(0xFF22C55E),
          secondary: Color(0xFF38BDF8),
          error: Color(0xFFEF4444),
        ),
      ),
      home: const ScalperHomePage(),
    );
  }
}

enum TradeSide { long, short }

class Candle {
  final int t;
  final bool isClosed;
  double o, h, l, c;
  Candle({
    required this.t,
    required this.o,
    required this.h,
    required this.l,
    required this.c,
    this.isClosed = false,
  });
}

class PaperPosition {
  final String id;
  final TradeSide side;
  final double entry, sl, tp;
  double size, risk;
  final int entryCandleT;
  PaperPosition({
    required this.id,
    required this.side,
    required this.entry,
    required this.size,
    required this.sl,
    required this.tp,
    required this.risk,
    required this.entryCandleT,
  });
  double pnl(double p) =>
      side == TradeSide.long ? (p - entry) * size : (entry - p) * size;
  double pct(double p) => entry == 0
      ? 0
      : (side == TradeSide.long ? (p - entry) / entry : (entry - p) / entry) *
            100;
}

class HistoryItem {
  final TradeSide side;
  final double entry, exit, pnl, pct;
  final String reason;
  final String time;
  HistoryItem({
    required this.side,
    required this.entry,
    required this.exit,
    required this.pnl,
    required this.pct,
    required this.reason,
    required this.time,
  });
  Map<String, dynamic> toJson() => {
        'side': side.name,
        'entry': entry,
        'exit': exit,
        'pnl': pnl,
        'pct': pct,
        'reason': reason,
        'time': time,
      };
  factory HistoryItem.fromJson(Map<String, dynamic> j) => HistoryItem(
        side: j['side'] == 'short' ? TradeSide.short : TradeSide.long,
        entry: (j['entry'] as num?)?.toDouble() ?? 0,
        exit: (j['exit'] as num?)?.toDouble() ?? 0,
        pnl: (j['pnl'] as num?)?.toDouble() ?? 0,
        pct: (j['pct'] as num?)?.toDouble() ?? 0,
        reason: j['reason']?.toString() ?? '',
        time: j['time']?.toString() ?? '',
      );
}

class ScalperHomePage extends StatefulWidget {
  const ScalperHomePage({super.key});
  @override
  State<ScalperHomePage> createState() => _ScalperHomePageState();
}

class _ScalperHomePageState extends State<ScalperHomePage>
    with WidgetsBindingObserver {
  WebSocketChannel? _tradeCh, _klineCh;
  StreamSubscription? _tradeSub, _klineSub;
  Timer? _watchdogTimer;

  int tab = 0, closed = 0, wins = 0;
  bool running = false;
  String connStatus = 'OFF';
  double? lastPrice;
  DateTime? _lastTickAt;
  double balance = 1000.0;
  String? selectedId;

  // متغيرات عرض الشارت فقط (لا تؤثر على الاستراتيجية)
  int visibleCandles = 45;
  int scrollOffset = 0;
  int _scaleStartVisible = 45;
  double _panStartX = 0;
  int _panStartOffset = 0;

  // متغيرات الاستراتيجية
  double? ema9, ema21, ema50;
  int? _lastProcessedCandleT;
  DateTime? lastEntry;
  DateTime? lastLongSlTime;
  DateTime? lastShortSlTime;

  final List<Candle> candles = [];
  final List<PaperPosition> openPos = [];
  final List<HistoryItem> history = [];

  int _historyCountOnPause = 0;
  String? _backgroundBanner;

  @override
  void initState() {
    super.initState();
    WidgetsBinding.instance.addObserver(this);
    _load();
  }

  @override
  void didChangeAppLifecycleState(AppLifecycleState state) {
    if (state == AppLifecycleState.paused || state == AppLifecycleState.inactive) {
      _historyCountOnPause = history.length;
      _save();
    } else if (state == AppLifecycleState.resumed) {
      _load().then((_) {
        if (!mounted) return;
        final added = history.length - _historyCountOnPause;
        if (added > 0) {
          final latest = history.first;
          final sign = latest.pnl >= 0 ? '+' : '';
          setState(() {
            _backgroundBanner =
                'تم تسجيل $added عملية أثناء غيابك — آخرها: $sign${latest.pct.toStringAsFixed(2)}%';
          });
        }
      });
      if (running) {
        _reconnectSockets();
      }
    }
  }

  Future<void> _load() async {
    final p = await SharedPreferences.getInstance();
    balance = p.getDouble('bal') ?? 1000.0;
    closed = p.getInt('closed') ?? 0;
    wins = p.getInt('wins') ?? 0;
    final list = p.getStringList('hist') ?? [];
    final parsed = <HistoryItem>[];
    for (final item in list) {
      try {
        parsed.add(
          HistoryItem.fromJson(jsonDecode(item) as Map<String, dynamic>),
        );
      } catch (_) {}
    }
    history
      ..clear()
      ..addAll(parsed);
    if (mounted) setState(() {});
  }

  Future<void> _save() async {
    final p = await SharedPreferences.getInstance();
    await p.setDouble('bal', balance);
    await p.setInt('closed', closed);
    await p.setInt('wins', wins);
    await p.setStringList(
      'hist',
      history.take(250).map((e) => jsonEncode(e.toJson())).toList(),
    );
  }

  void _toggle() {
    if (running) {
      _stopBot();
      return;
    }
    running = true;
    _backgroundBanner = null;
    _startWatchdog();
    _reconnectSockets();
  }

  void _stopBot() {
    _watchdogTimer?.cancel();
    _watchdogTimer = null;
    _tradeSub?.cancel();
    _klineSub?.cancel();
    _tradeCh?.sink.close();
    _klineCh?.sink.close();
    _tradeSub = null;
    _klineSub = null;
    _tradeCh = null;
    _klineCh = null;
    if (mounted) {
      setState(() {
        running = false;
        connStatus = 'OFF';
      });
    }
  }

  void _startWatchdog() {
    _watchdogTimer?.cancel();
    _watchdogTimer = Timer.periodic(const Duration(seconds: 10), (_) {
      if (!running || !mounted) return;
      final last = _lastTickAt;
      if (last == null || DateTime.now().difference(last).inSeconds > 20) {
        _reconnectSockets();
      }
    });
  }

  void _reconnectSockets() {
    if (!running || !mounted) return;
    setState(() => connStatus = 'RECONNECTING');

    _tradeSub?.cancel();
    _klineSub?.cancel();
    _tradeCh?.sink.close();
    _klineCh?.sink.close();

    _tradeCh = WebSocketChannel.connect(
      Uri.parse('wss://stream.binance.com:9443/ws/btcusdt@trade'),
    );
    _klineCh = WebSocketChannel.connect(
      Uri.parse('wss://stream.binance.com:9443/ws/btcusdt@kline_1m'),
    );

    _tradeSub = _tradeCh!.stream.listen((e) {
      try {
        final d = jsonDecode(e.toString()) as Map<String, dynamic>;
        final price = double.tryParse(d['p'].toString());
        if (price != null) {
          _lastTickAt = DateTime.now();
          if (connStatus != 'LIVE' && mounted) {
            setState(() => connStatus = 'LIVE');
          }
          _onTick(price);
        }
      } catch (_) {}
    }, onError: (_) {
      if (running && mounted) setState(() => connStatus = 'RECONNECTING');
    });

    _klineSub = _klineCh!.stream.listen((e) {
      try {
        final d = jsonDecode(e.toString()) as Map<String, dynamic>;
        final k = d['k'] as Map<String, dynamic>?;
        if (k == null) return;
        _lastTickAt = DateTime.now();
        final c = Candle(
          t: (k['t'] as num).toInt(),
          o: double.tryParse(k['o'].toString()) ?? 0,
          h: double.tryParse(k['h'].toString()) ?? 0,
          l: double.tryParse(k['l'].toString()) ?? 0,
          c: double.tryParse(k['c'].toString()) ?? 0,
          isClosed: k['x'] == true,
        );
        if (candles.isEmpty || candles.last.t < c.t) {
          candles.add(c);
          if (candles.length > 160) candles.removeAt(0);
        } else if (candles.last.t == c.t) {
          candles[candles.length - 1] = c;
        }
        if (c.isClosed && _lastProcessedCandleT != c.t) {
          _lastProcessedCandleT = c.t;
          _onClosedCandle(c);
        }
        if (mounted) setState(() {});
      } catch (_) {}
    }, onError: (_) {
      if (running && mounted) setState(() => connStatus = 'RECONNECTING');
    });
  }

  double _emaStep(double? prev, double price, int period) {
    if (prev == null) return price;
    final k = 2.0 / (period + 1.0);
    return price * k + prev * (1.0 - k);
  }

  double _rsiFromClosedCandles(int period) {
    final closedList = candles.where((c) => c.isClosed).toList();
    if (closedList.length <= period) return 50.0;
    double gains = 0, losses = 0;
    for (int i = closedList.length - period; i < closedList.length; i++) {
      final diff = closedList[i].c - closedList[i - 1].c;
      if (diff >= 0) {
        gains += diff;
      } else {
        losses += diff.abs();
      }
    }
    if (losses == 0) return 100.0;
    final rs = gains / losses;
    return 100.0 - (100.0 / (1.0 + rs));
  }

  double _swingRangeSlDistance(Candle latest) {
    final slice =
        candles.length > 14 ? candles.sublist(candles.length - 14) : candles;
    double avgRange = 0;
    for (final c in slice) {
      avgRange += (c.h - c.l).abs();
    }
    avgRange = slice.isEmpty ? 0 : avgRange / slice.length;
    return max(latest.c * 0.0025, avgRange * 1.35);
  }

  void _onClosedCandle(Candle c) {
    ema9 = _emaStep(ema9, c.c, 9);
    ema21 = _emaStep(ema21, c.c, 21);
    ema50 = _emaStep(ema50, c.c, 50);

    if (ema9 == null || ema21 == null || ema50 == null) return;
    if (openPos.length >= 3) return;

    final coolOk = lastEntry == null ||
        DateTime.now().difference(lastEntry!).inSeconds >= 60;
    final farOk = openPos.every(
      (pos) => (c.c - pos.entry).abs() / c.c >= 0.003,
    );
    if (!coolOk || !farOk) return;

    final rsi = _rsiFromClosedCandles(14);
    final longCooldownOk = lastLongSlTime == null ||
        DateTime.now().difference(lastLongSlTime!).inMinutes >= 3;
    final shortCooldownOk = lastShortSlTime == null ||
        DateTime.now().difference(lastShortSlTime!).inMinutes >= 3;

    TradeSide? side;
    final longCount = openPos.where((x) => x.side == TradeSide.long).length;
    final shortCount = openPos.where((x) => x.side == TradeSide.short).length;

    if (longCooldownOk &&
        longCount < 2 &&
        c.c > ema50! &&
        ema9! > ema21! &&
        c.c >= c.o &&
        rsi >= 45 &&
        rsi <= 66) {
      side = TradeSide.long;
    } else if (shortCooldownOk &&
        shortCount < 2 &&
        c.c < ema50! &&
        ema9! < ema21! &&
        c.c <= c.o &&
        rsi >= 34 &&
        rsi <= 55) {
      side = TradeSide.short;
    }

    if (side == null) return;

    final dist = _swingRangeSlDistance(c);
    final risk = balance * 0.015;
    final size = (risk / dist).clamp(0.001, (balance * 0.25) / c.c);
    balance -= c.c * size * 0.0005;

    final pos = PaperPosition(
      id: DateTime.now().microsecondsSinceEpoch.toString(),
      side: side,
      entry: c.c,
      size: size,
      sl: side == TradeSide.long ? c.c - dist : c.c + dist,
      tp: side == TradeSide.long ? c.c + dist * 1.8 : c.c - dist * 1.8,
      risk: risk,
      entryCandleT: c.t,
    );
    openPos.add(pos);
    selectedId = pos
