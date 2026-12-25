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
      theme: ThemeData.dark().copyWith(scaffoldBackgroundColor: const Color(0xFF0B0E14)),
      home: const ScalperHomePage(),
    );
  }
}

enum TradeSide { long, short }

class Candle {
  final int t;
  double o, h, l, c;
  Candle({required this.t, required this.o, required this.h, required this.l, required this.c});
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
  double pnl(double p) => side == TradeSide.long ? (p - entry) * size : (entry - p) * size;
  double pct(double p) => entry == 0 ? 0 : (side == TradeSide.long ? (p - entry) / entry : (entry - p) / entry) * 100;
}

class HistoryItem {
  final TradeSide side;
  final double entry, exit, pnl, pct;
  final String reason;
  final String time;
  HistoryItem({required this.side, required this.entry, required this.exit, required this.pnl, required this.pct, required this.reason, required this.time});
  Map<String, dynamic> toJson() => {'side': side.name, 'entry': entry, 'exit': exit, 'pnl': pnl, 'pct': pct, 'reason': reason, 'time': time};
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

class _ScalperHomePageState extends State<ScalperHomePage> {
  WebSocketChannel? _tradeCh, _klineCh;
  StreamSubscription? _tradeSub, _klineSub;
  int tab = 0, closed = 0, wins = 0;
  bool running = false;
  double? lastPrice;
  double balance = 1000.0;
  String? selectedId;
  double? ema9, ema21, prev9, prev21;
  DateTime? lastEntry;
  final List<Candle> candles = [];
  final List<double> prices = [];
  final List<PaperPosition> openPos = [];
  final List<HistoryItem> history = [];

  @override
  void initState() {
    super.initState();
    _load();
  }

  Future<void> _load() async {
    final p = await SharedPreferences.getInstance();
    balance = p.getDouble('bal') ?? 1000.0;
    closed = p.getInt('closed') ?? 0;
    wins = p.getInt('wins') ?? 0;
    final list = p.getStringList('hist') ?? [];
    history
      ..clear()
      ..addAll(list.map((e) => HistoryItem.fromJson(jsonDecode(e) as Map<String, dynamic>)));
    if (mounted) setState(() {});
  }

  Future<void> _save() async {
    final p = await SharedPreferences.getInstance();
    await p.setDouble('bal', balance);
    await p.setInt('closed', closed);
    await p.setInt('wins', wins);
    await p.setStringList('hist', history.take(250).map((e) => jsonEncode(e.toJson())).toList());
  }

  void _toggle() {
    if (running) {
      _tradeSub?.cancel();
      _klineSub?.cancel();
      _tradeCh?.sink.close();
      _klineCh?.sink.close();
      setState(() => running = false);
      return;
    }
    _tradeCh = WebSocketChannel.connect(Uri.parse('wss://stream.binance.com:9443/ws/btcusdt@trade'));
    _klineCh = WebSocketChannel.connect(Uri.parse('wss://stream.binance.com:9443/ws/btcusdt@kline_1m'));
    setState(() => running = true);
    _tradeSub = _tradeCh!.stream.listen((e) {
      try {
        final d = jsonDecode(e.toString()) as Map<String, dynamic>;
        final price = double.tryParse(d['p'].toString());
        if (price != null) _onTick(price);
      } catch (_) {}
    }, onError: (_) {});
    _klineSub = _klineCh!.stream.listen((e) {
      try {
        final d = jsonDecode(e.toString()) as Map<String, dynamic>;
        final k = d['k'] as Map<String, dynamic>?;
        if (k == null) return;
        final c = Candle(
          t: (k['t'] as num).toInt(),
          o: double.tryParse(k['o'].toString()) ?? 0,
          h: double.tryParse(k['h'].toString()) ?? 0,
          l: double.tryParse(k['l'].toString()) ?? 0,
          c: double.tryParse(k['c'].toString()) ?? 0,
        );
        if (candles.isEmpty || candles.last.t < c.t) {
          candles.add(c);
          if (candles.length > 80) candles.removeAt(0);
        } else if (candles.last.t == c.t) {
          candles[candles.length - 1] = c;
        }
        if (mounted) setState(() {});
      } catch (_) {}
    }, onError: (_) {});
  }

  double _ema(double? prev, double p, int n) => prev == null ? p : p * (2 / (n + 1)) + prev * (1 - 2 / (n + 1));

  double _rsi() {
    if (prices.length <= 14) return 50;
    double g = 0, l = 0;
    for (int i = prices.length - 14; i < prices.length; i++) {
      final d = prices[i] - prices[i - 1];
      if (d >= 0) g += d; else l += d.abs();
    }
    return l == 0 ? 100 : 100 - (100 / (1 + g / l));
  }

  void _onTick(double p) {
    prices.add(p);
    if (prices.length > 200) prices.removeAt(0);
    prev9 = ema9;
    prev21 = ema21;
    ema9 = _ema(ema9, p, 9);
    ema21 = _ema(ema21, p, 21);

    for (final pos in List<PaperPosition>.from(openPos)) {
      final hitSl = pos.side == TradeSide.long ? p <= pos.sl : p >= pos.sl;
      final hitTp = pos.side == TradeSide.long ? p >= pos.tp : p <= pos.tp;
      if (hitSl || hitTp) _close(pos, p, 1.0, hitTp ? 'TP' : 'SL');
    }

    if (ema9 != null && ema21 != null && prev9 != null && prev21 != null && openPos.length < 3) {
      final coolOk = lastEntry == null || DateTime.now().difference(lastEntry!).inSeconds >= 45;
      final farOk = openPos.every((pos) => (p - pos.entry).abs() / p >= 0.0025);
      final rsi = _rsi();
      TradeSide? side;
      if (coolOk && farOk && ((prev9! <= prev21! && ema9! > ema21!) || (ema9! > ema21! && p > ema21!)) && rsi < 68 && openPos.where((x) => x.side == TradeSide.long).length < 2) {
        side = TradeSide.long;
      } else if (coolOk && farOk && ((prev9! >= prev21! && ema9! < ema21!) || (ema9! < ema21! && p < ema21!)) && rsi > 32 && openPos.where((x) => x.side == TradeSide.short).length < 2) {
        side = TradeSide.short;
      }
      if (side != null) {
        final dist = max(p * 0.003, 40.0);
        final risk = balance * 0.015;
        final size = (risk / dist).clamp(0.001, (balance * 0.25) / p);
        balance -= p * size * 0.0005;
        final pos = PaperPosition(
          id: DateTime.now().microsecondsSinceEpoch.toString(),
          side: side,
          entry: p,
          size: size,
          sl: side == TradeSide.long ? p - dist : p + dist,
          tp: side == TradeSide.long ? p + dist * 1.5 : p - dist * 1.5,
          risk: risk,
          entryCandleT: candles.isNotEmpty ? candles.last.t : 0,
        );
        openPos.add(pos);
        selectedId = pos.id;
        lastEntry = DateTime.now();
        _save();
      }
    }

    if (mounted) setState(() => lastPrice = p);
  }

  void _close(PaperPosition pos, double p, double frac, String reason) {
    final idx = openPos.indexWhere((x) => x.id == pos.id);
    if (idx == -1) return;
    final cSize = pos.size * frac;
    final gross = pos.side == TradeSide.long ? (p - pos.entry) * cSize : (pos.entry - p) * cSize;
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
        time: '${now.month}/${now.day} ${now.hour}:${now.minute.toString().padLeft(2, '0')}',
      ),
    );
    if (frac >= 0.999) {
      openPos.removeAt(idx);
      closed++;
      if (net > 0) wins++;
      if (selectedId == pos.id) selectedId = openPos.isNotEmpty ? openPos.last.id : null;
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
    _tradeSub?.cancel();
    _klineSub?.cancel();
    _tradeCh?.sink.close();
    _klineCh?.sink.close();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final p = lastPrice ?? (candles.isNotEmpty ? candles.last.c : 0.0);
    final active = openPos.where((x) => x.id == selectedId).firstOrNull ?? openPos.lastOrNull;
    return Scaffold(
      appBar: AppBar(
        backgroundColor: const Color(0xFF111622),
        title: Text(tab == 0 ? 'BTC/USDT Scalper' : 'تاريخ الصفقات'),
        actions: [
          IconButton(
            onPressed: tab == 0 ? _resetWallet : (history.isEmpty ? null : _clearHistory),
            icon: Icon(tab == 0 ? Icons.restart_alt : Icons.delete_outline),
          ),
        ],
      ),
      body: tab == 0 ? _tradeView(p, active) : _historyView(),
      bottomNavigationBar: BottomNavigationBar(
        currentIndex: tab,
        onTap: (i) => setState(() => tab = i),
        items: const [
          BottomNavigationBarItem(icon: Icon(Icons.candlestick_chart), label: 'التداول'),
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
        Container(
          padding: const EdgeInsets.all(14),
          decoration: BoxDecoration(color: const Color(0xFF151E30), borderRadius: BorderRadius.circular(14)),
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              Text('${p.toStringAsFixed(2)} USDT', style: const TextStyle(fontSize: 24, fontWeight: FontWeight.bold)),
              const SizedBox(height: 6),
              Text('الرصيد: ${balance.toStringAsFixed(2)} | مغلقة: $closed | النجاح: ${wr.toStringAsFixed(1)}%'),
            ],
          ),
        ),
        const SizedBox(height: 10),
        ElevatedButton(
          style: ElevatedButton.styleFrom(backgroundColor: running ? const Color(0xFF7F1D1D) : const Color(0xFF15803D)),
          onPressed: _toggle,
          child: Text(running ? 'إيقاف البوت' : 'تشغيل البوت التجريبي'),
        ),
        const SizedBox(height: 10),
        Container(
          height: 250,
          decoration: BoxDecoration(color: const Color(0xFF0F141F), borderRadius: BorderRadius.circular(14)),
          child: candles.length < 2
              ? const Center(child: Text('بانتظار الشموع...'))
              : CustomPaint(painter: _ChartPainter(candles, p, active)),
        ),
        const SizedBox(height: 12),
        ...openPos.map((pos) {
          final pct = pos.pct(p);
          final col = pct >= 0 ? const Color(0xFF22C55E) : const Color(0xFFEF4444);
          return Container(
            margin: const EdgeInsets.only(bottom: 10),
            padding: const EdgeInsets.all(12),
            decoration: BoxDecoration(color: const Color(0xFF131926), borderRadius: BorderRadius.circular(12)),
            child: Column(
              children: [
                Row(
                  children: [
                    Text('${pos.side == TradeSide.long ? 'LONG' : 'SHORT'} @ ${pos.entry.toStringAsFixed(1)}'),
                    const Spacer(),
                    Text('${pct >= 0 ? '+' : ''}${pct.toStringAsFixed(2)}%', style: TextStyle(color: col, fontWeight: FontWeight.bold)),
                  ],
                ),
                const SizedBox(height: 6),
                Row(
                  mainAxisAlignment: MainAxisAlignment.spaceBetween,
                  children: [
                    Text('SL: ${pos.sl.toStringAsFixed(1)}', style: const TextStyle(color: Color(0xFFEF4444))),
                    Text('TP: ${pos.tp.toStringAsFixed(1)}', style: const TextStyle(color: Color(0xFF22C55E))),
                  ],
                ),
                const SizedBox(height: 8),
                ElevatedButton(
                  style: ElevatedButton.styleFrom(backgroundColor: const Color(0xFF991B1B)),
                  onPressed: () => _close(pos, p, 1.0, 'يدوي'),
                  child: const Text('إنهاء الصفقة'),
                ),
                Row(
                  children: [25, 50, 75].map((pctClose) {
                    return Expanded(
                      child: Padding(
                        padding: const EdgeInsets.symmetric(horizontal: 2),
                        child: OutlinedButton(
                          onPressed: () => _close(pos, p, pctClose / 100.0, 'جزئي'),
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
    if (history.isEmpty) return const Center(child: Text('لا توجد عمليات محفوظة'));
    return ListView.builder(
      padding: const EdgeInsets.all(14),
      itemCount: history.length,
      itemBuilder: (_, i) {
        final h = history[i];
        final col = h.pnl >= 0 ? const Color(0xFF22C55E) : const Color(0xFFEF4444);
        return Container(
          margin: const EdgeInsets.only(bottom: 8),
          padding: const EdgeInsets.all(12),
          decoration: BoxDecoration(color: const Color(0xFF131926), borderRadius: BorderRadius.circular(12)),
          child: Row(
            children: [
              Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text('${h.side == TradeSide.long ? 'LONG' : 'SHORT'} • ${h.reason}'),
                  Text('${h.entry.toStringAsFixed(1)} → ${h.exit.toStringAsFixed(1)} (${h.time})', style: const TextStyle(fontSize: 12, color: Colors.white60)),
                ],
              ),
              const Spacer(),
              Text('${h.pnl >= 0 ? '+' : ''}${h.pct.toStringAsFixed(2)}%', style: TextStyle(color: col, fontWeight: FontWeight.bold)),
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
  _ChartPainter(this.candles, this.price, this.pos);

  @override
  void paint(Canvas canvas, Size size) {
    final vis = candles.length > 45 ? candles.sublist(candles.length - 45) : candles;
    final w = max(10.0, size.width - 70);
    final vals = <double>[...vis.map((e) => e.h), ...vis.map((e) => e.l), price];
    if (pos != null) vals.addAll([pos!.entry, pos!.sl, pos!.tp]);
    final minV = vals.reduce(min);
    final maxV = vals.reduce(max);
    final span = max(1e-6, maxV - minV);
    double yOf(double v) => size.height * (1 - ((v - minV) / span).clamp(0.0, 1.0));
    final step = w / vis.length;

    for (int i = 0; i < vis.length; i++) {
      final c = vis[i];
      final x = i * step + step / 2;
      final col = c.c >= c.o ? const Color(0xFF22C55E) : const Color(0xFFEF4444);
      canvas.drawLine(Offset(x, yOf(c.h)), Offset(x, yOf(c.l)), Paint()..color = col);
      canvas.drawRect(Rect.fromLTWH(x - step * 0.3, min(yOf(c.o), yOf(c.c)), step * 0.6, max(2.0, (yOf(c.o) - yOf(c.c)).abs())), Paint()..color = col);
    }

    if (pos != null) {
      void line(double v, Color col, String tag) {
        final y = yOf(v);
        canvas.drawLine(Offset(0, y), Offset(w, y), Paint()..color = col..strokeWidth = 1.4);
        final tp = TextPainter(text: TextSpan(text: '$tag ${v.toStringAsFixed(0)}', style: TextStyle(color: col, fontSize: 10)), textDirection: TextDirection.ltr)..layout();
        tp.paint(canvas, Offset(w + 4, (y - 6).clamp(0, size.height - 14)));
      }
      line(pos!.tp, const Color(0xFF22C55E), 'TP');
      line(pos!.sl, const Color(0xFFEF4444), 'SL');
      var idx = vis.indexWhere((c) => c.t >= pos!.entryCandleT);
      if (idx == -1) idx = vis.length - 1;
      canvas.drawCircle(Offset(idx * step + step / 2, yOf(pos!.entry)), 6, Paint()..color = const Color(0xFF38BDF8));
    }
  }

  @override
  bool shouldRepaint(covariant _ChartPainter oldDelegate) => true;
}
