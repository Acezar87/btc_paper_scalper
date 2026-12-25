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
    selectedId = pos.id;
    lastEntry = DateTime.now();
    _save();
  }

  void _onTick(double p) {
    for (final pos in List<PaperPosition>.from(openPos)) {
      final hitSl = pos.side == TradeSide.long ? p <= pos.sl : p >= pos.sl;
      final hitTp = pos.side == TradeSide.long ? p >= pos.tp : p <= pos.tp;
      if (hitSl || hitTp) {
        if (hitSl) {
          if (pos.side == TradeSide.long) {
            lastLongSlTime = DateTime.now();
          } else {
            lastShortSlTime = DateTime.now();
          }
        }
        _close(pos, p, 1.0, hitTp ? 'TP' : 'SL');
      }
    }
    if (mounted) setState(() => lastPrice = p);
  }

  void _close(PaperPosition pos, double p, double frac, String reason) {
    final idx = openPos.indexWhere((x) => x.id == pos.id);
    if (idx == -1) return;
    final cSize = pos.size * frac;
    final gross = pos.side == TradeSide.long
        ? (p - pos.entry) * cSize
        : (pos.entry - p) * cSize;
    final net = gross - (p * cSize * 0.0005);
    balance += net;

    final now = DateTime.now();
    history.insert(
      0,
      HistoryItem(
        side: pos.side,
        entry: pos.entry,
        exit: p,
        pnl: net,
        pct: pos.pct(p),
        reason: frac >= 0.999 ? reason : 'جزئي ${(frac * 100).toInt()}%',
        time:
            '${now.month}/${now.day} ${now.hour}:${now.minute.toString().padLeft(2, '0')}',
      ),
    );

    if (frac >= 0.999) {
      openPos.removeAt(idx);
      closed++;
      if (net > 0) wins++;
      if (selectedId == pos.id) {
        selectedId = openPos.isNotEmpty ? openPos.last.id : null;
      }
    } else {
      pos.size -= cSize;
      pos.risk *= (1 - frac);
    }
    _save();
    if (mounted) setState(() {});
  }

  Future<void> _resetWallet() async {
    setState(() {
      balance = 1000.0;
      closed = 0;
      wins = 0;
      openPos.clear();
      selectedId = null;
      lastLongSlTime = null;
      lastShortSlTime = null;
    });
    await _save();
  }

  Future<void> _clearHistory() async {
    setState(() {
      history.clear();
      closed = 0;
      wins = 0;
    });
    await _save();
  }

  @override
  void dispose() {
    WidgetsBinding.instance.removeObserver(this);
    _stopBot();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final p = lastPrice ?? (candles.isNotEmpty ? candles.last.c : 0.0);
    final active = openPos.where((x) => x.id == selectedId).firstOrNull ??
        openPos.lastOrNull;
    final statusColor = connStatus == 'LIVE'
        ? const Color(0xFF22C55E)
        : (connStatus == 'RECONNECTING'
            ? const Color(0xFFF59E0B)
            : Colors.grey);

    return Scaffold(
      appBar: AppBar(
        backgroundColor: const Color(0xFF111622),
        title: Text(tab == 0 ? 'BTC/USDT Scalper' : 'تاريخ الصفقات'),
        actions: [
          IconButton(
            onPressed: tab == 0
                ? _resetWallet
                : (history.isEmpty ? null : _clearHistory),
            icon: Icon(tab == 0 ? Icons.restart_alt : Icons.delete_outline),
          ),
          Padding(
            padding: const EdgeInsets.symmetric(horizontal: 10),
            child: Row(
              children: [
                Icon(Icons.circle, size: 10, color: statusColor),
                const SizedBox(width: 5),
                Text(connStatus, style: const TextStyle(fontSize: 11)),
              ],
            ),
          ),
        ],
      ),
      body: tab == 0 ? _tradeView(p, active) : _historyView(),
      bottomNavigationBar: BottomNavigationBar(
        currentIndex: tab,
        onTap: (i) => setState(() => tab = i),
        items: const [
          BottomNavigationBarItem(
            icon: Icon(Icons.candlestick_chart),
            label: 'التداول',
          ),
          BottomNavigationBarItem(icon: Icon(Icons.history), label: 'التاريخ'),
        ],
      ),
    );
  }

  Widget _tradeView(double p, PaperPosition? active) {
    final wr = closed == 0 ? 0.0 : wins / closed * 100;
    return ListView(
      padding: const EdgeInsets.all(14),
      children: [
        if (_backgroundBanner != null) ...[
          Container(
            padding: const EdgeInsets.all(10),
            margin: const EdgeInsets.only(bottom: 10),
            decoration: BoxDecoration(
              color: const Color(0xFF1E293B),
              borderRadius: BorderRadius.circular(10),
              border: Border.all(color: const Color(0xFF38BDF8)),
            ),
            child: Row(
              children: [
                Expanded(
                  child: Text(
                    _backgroundBanner!,
                    style: const TextStyle(fontSize: 12),
                  ),
                ),
                IconButton(
                  padding: EdgeInsets.zero,
                  constraints: const BoxConstraints(),
                  icon: const Icon(Icons.close, size: 16),
                  onPressed: () => setState(() => _backgroundBanner = null),
                ),
              ],
            ),
          ),
        ],
        Container(
          padding: const EdgeInsets.all(14),
          decoration: BoxDecoration(
            color: const Color(0xFF151E30),
            borderRadius: BorderRadius.circular(14),
          ),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              Text(
                '${p.toStringAsFixed(2)} USDT',
                textDirection: TextDirection.ltr,
                style:
                    const TextStyle(fontSize: 24, fontWeight: FontWeight.bold),
              ),
              const SizedBox(height: 6),
              Text(
                'Balance: ${balance.toStringAsFixed(2)} | Closed: $closed | Win: ${wr.toStringAsFixed(1)}%',
                textDirection: TextDirection.ltr,
              ),
            ],
          ),
        ),
        const SizedBox(height: 10),
        ElevatedButton(
          style: ElevatedButton.styleFrom(
            backgroundColor:
                running ? const Color(0xFF7F1D1D) : const Color(0xFF15803D),
          ),
          onPressed: _toggle,
          child: Text(running ? 'إيقاف البوت' : 'تشغيل البوت التجريبي'),
        ),
        const SizedBox(height: 10),
        Row(
          children: [
            const Text('عرض الشموع:', style: TextStyle(fontSize: 12)),
            const Spacer(),
            IconButton(
              icon: const Icon(Icons.zoom_in, size: 20),
              onPressed: () => setState(() {
                visibleCandles = (visibleCandles - 8).clamp(18, 120);
              }),
            ),
            IconButton(
              icon: const Icon(Icons.zoom_out, size: 20),
              onPressed: () => setState(() {
                visibleCandles = (visibleCandles + 8).clamp(18, 120);
              }),
            ),
            TextButton(
              onPressed: () => setState(() {
                visibleCandles = 45;
                scrollOffset = 0;
              }),
              child: const Text('إعادة ضبط', style: TextStyle(fontSize: 12)),
            ),
          ],
        ),
        Container(
          height: 260,
          decoration: BoxDecoration(
            color: const Color(0xFF0F141F),
            borderRadius: BorderRadius.circular(14),
          ),
          child: candles.length < 2
              ? const Center(child: Text('بانتظار الشموع...'))
              : GestureDetector(
                  onScaleStart: (details) {
                    _scaleStartVisible = visibleCandles;
                    _panStartX = details.focalPoint.dx;
                    _panStartOffset = scrollOffset;
                  },
                  onScaleUpdate: (details) {
                    setState(() {
                      if ((details.scale - 1.0).abs() > 0.03) {
                        visibleCandles = (_scaleStartVisible / details.scale)
                            .round()
                            .clamp(18, 120);
                      }
                      final dx = details.focalPoint.dx - _panStartX;
                      final deltaCandles = (dx / 10).round();
                      final maxOffset = max(0, candles.length - visibleCandles);
                      scrollOffset =
                          (_panStartOffset + deltaCandles).clamp(0, maxOffset);
                    });
                  },
                  child: CustomPaint(
                    painter: _ChartPainter(
                      candles,
                      p,
                      active,
                      visibleCandles: visibleCandles,
                      scrollOffset: scrollOffset,
                    ),
                    child: Container(),
                  ),
                ),
        ),
        const SizedBox(height: 12),
        ...openPos.map((pos) {
          final pct = pos.pct(p);
          final col =
              pct >= 0 ? const Color(0xFF22C55E) : const Color(0xFFEF4444);
          return Container(
            margin: const EdgeInsets.only(bottom: 10),
            padding: const EdgeInsets.all(12),
            decoration: BoxDecoration(
              color: const Color(0xFF131926),
              borderRadius: BorderRadius.circular(12),
            ),
            child: Column(
              children: [
                Row(
                  children: [
                    Text(
                      '${pos.side == TradeSide.long ? 'LONG' : 'SHORT'} @ ${pos.entry.toStringAsFixed(1)}',
                    ),
                    const Spacer(),
                    Text(
                      '${pct >= 0 ? '+' : ''}${pct.toStringAsFixed(2)}%',
                      style: TextStyle(color: col, fontWeight: FontWeight.bold),
                    ),
                  ],
                ),
                const SizedBox(height: 6),
                Row(
                  mainAxisAlignment: MainAxisAlignment.spaceBetween,
                  children: [
                    Text(
                      'SL: ${pos.sl.toStringAsFixed(1)}',
                      style: const TextStyle(color: Color(0xFFEF4444)),
                    ),
                    Text(
                      'TP: ${pos.tp.toStringAsFixed(1)}',
                      style: const TextStyle(color: Color(0xFF22C55E)),
                    ),
                  ],
                ),
                const SizedBox(height: 8),
                ElevatedButton(
                  style: ElevatedButton.styleFrom(
                    backgroundColor: const Color(0xFF991B1B),
                  ),
                  onPressed: () => _close(pos, p, 1.0, 'يدوي'),
                  child: const Text('إنهاء الصفقة'),
                ),
                Row(
                  children: [25, 50, 75].map((pctClose) {
                    return Expanded(
                      child: Padding(
                        padding: const EdgeInsets.symmetric(horizontal: 2),
                        child: OutlinedButton(
                          onPressed: () =>
                              _close(pos, p, pctClose / 100.0, 'جزئي'),
                          child: Text('$pctClose%'),
                        ),
                      ),
                    );
                  }).toList(),
                ),
              ],
            ),
          );
        }),
      ],
    );
  }

  Widget _historyView() {
    if (history.isEmpty) {
      return const Center(child: Text('لا توجد عمليات محفوظة'));
    }
    return ListView.builder(
      padding: const EdgeInsets.all(14),
      itemCount: history.length,
      itemBuilder: (_, i) {
        final h = history[i];
        final col =
            h.pnl >= 0 ? const Color(0xFF22C55E) : const Color(0xFFEF4444);
        return Container(
          margin: const EdgeInsets.only(bottom: 8),
          padding: const EdgeInsets.all(12),
          decoration: BoxDecoration(
            color: const Color(0xFF131926),
            borderRadius: BorderRadius.circular(12),
          ),
          child: Row(
            children: [
              Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text(
                    '${h.side == TradeSide.long ? 'LONG' : 'SHORT'} • ${h.reason}',
                  ),
                  Text(
                    '${h.entry.toStringAsFixed(1)} → ${h.exit.toStringAsFixed(1)} (${h.time})',
                    style: const TextStyle(fontSize: 12, color: Colors.white60),
                  ),
                ],
              ),
              const Spacer(),
              Text(
                '${h.pnl >= 0 ? '+' : ''}${h.pct.toStringAsFixed(2)}%',
                style: TextStyle(color: col, fontWeight: FontWeight.bold),
              ),
            ],
          ),
        );
      },
    );
  }
}

class _ChartPainter extends CustomPainter {
  final List<Candle> candles;
  final double price;
  final PaperPosition? pos;
  final int visibleCandles;
  final int scrollOffset;

  _ChartPainter(
    this.candles,
    this.price,
    this.pos, {
    required this.visibleCandles,
    required this.scrollOffset,
  });

  @override
  void paint(Canvas canvas, Size size) {
    final count = min(visibleCandles, candles.length);
    final maxOffset = max(0, candles.length - count);
    final safeOffset = scrollOffset.clamp(0, maxOffset);
    final end = candles.length - safeOffset;
    final start = max(0, end - count);
    final vis = candles.sublist(start, end);

    final w = max(10.0, size.width - 72);
    final vals = <double>[
      ...vis.map((e) => e.h),
      ...vis.map((e) => e.l),
      if (price > 0) price,
    ];
    if (pos != null) vals.addAll([pos!.entry, pos!.sl, pos!.tp]);
    final minV = vals.reduce(min);
    final maxV = vals.reduce(max);
    final span = max(1e-6, maxV - minV);
    double yOf(double v) =>
        size.height * (1 - ((v - minV) / span).clamp(0.0, 1.0));
    final step = w / max(1, vis.length);
    final bodyW = max(2.0, step * 0.65);

    // شبكة أفقية خفيفة
    final gridPaint = Paint()
      ..color = Colors.white10
      ..strokeWidth = 0.8;
    for (int g = 1; g <= 3; g++) {
      final gy = size.height * (g / 4);
      canvas.drawLine(Offset(0, gy), Offset(w, gy), gridPaint);
    }

    for (int i = 0; i < vis.length; i++) {
      final c = vis[i];
      final x = i * step + step / 2;
      final col =
          c.c >= c.o ? const Color(0xFF22C55E) : const Color(0xFFEF4444);
      canvas.drawLine(
        Offset(x, yOf(c.h)),
        Offset(x, yOf(c.l)),
        Paint()
          ..color = col
          ..strokeWidth = 1.1,
      );
      canvas.drawRect(
        Rect.fromLTWH(
          x - bodyW / 2,
          min(yOf(c.o), yOf(c.c)),
          bodyW,
          max(2.0, (yOf(c.o) - yOf(c.c)).abs()),
        ),
        Paint()..color = col,
      );
    }

    if (pos != null) {
      void line(double v, Color col, String tag) {
        final y = yOf(v);
        canvas.drawLine(
          Offset(0, y),
          Offset(w, y),
          Paint()
            ..color = col
            ..strokeWidth = 1.4,
        );
        final tp = TextPainter(
          text: TextSpan(
            text: '$tag ${v.toStringAsFixed(0)}',
            style: TextStyle(color: col, fontSize: 10),
          ),
          textDirection: TextDirection.ltr,
        )..layout();
        tp.paint(canvas, Offset(w + 4, (y - 6).clamp(0, size.height - 14)));
      }

      line(pos!.tp, const Color(0xFF22C55E), 'TP');
      line(pos!.sl, const Color(0xFFEF4444), 'SL');

      var idx = vis.indexWhere((c) => c.t >= pos!.entryCandleT);
      if (idx != -1) {
        canvas.drawCircle(
          Offset(idx * step + step / 2, yOf(pos!.entry)),
          6,
          Paint()..color = const Color(0xFF38BDF8),
        );
      }
    }
  }

  @override
  bool shouldRepaint(covariant _ChartPainter oldDelegate) => true;
}
