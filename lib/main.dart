import 'dart:async';
import 'dart:convert';
import 'dart:math';
import 'package:flutter/material.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

void main() {
  runApp(const PaperScalperApp());
}

class PaperScalperApp extends StatelessWidget {
  const PaperScalperApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      debugShowCheckedModeBanner: false,
      theme: ThemeData.dark(),
      home: const ScalperHomePage(),
    );
  }
}

enum TradeSide { long, short }

class PaperPosition {
  final String id;
  final TradeSide side;
  final double entryPrice;
  final double sizeBtc;
  final double sl;
  final double tp;
  final double riskUsdt;
  final DateTime openedAt;

  PaperPosition({
    required this.id,
    required this.side,
    required this.entryPrice,
    required this.sizeBtc,
    required this.sl,
    required this.tp,
    required this.riskUsdt,
    required this.openedAt,
  });
}

class ScalperHomePage extends StatefulWidget {
  const ScalperHomePage({super.key});

  @override
  State<ScalperHomePage> createState() => _ScalperHomePageState();
}

class _ScalperHomePageState extends State<ScalperHomePage> {
  WebSocketChannel? _channel;
  StreamSubscription? _sub;

  bool isRunning = false;
  double? lastPrice;
  double balanceUsdt = 1000.0;

  // إعدادات إدارة المخاطرة وتعدد الصفقات
  static const int maxOpenPositions = 3;
  static const double riskPerTradePct = 0.015; // 1.5% لكل صفقة
  static const double maxTotalRiskPct = 0.045; // 4.5% حد أقصى للمخاطرة المفتوحة
  static const double feeRate = 0.0005; // 0.05% تقدير عمولة واقعي
  static const double minEntrySpacingPct = 0.0025; // 0.25% فرق سعر بين الصفقات
  static const Duration minEntryCooldown = Duration(seconds: 45);

  final List<double> prices = [];
  double? ema9;
  double? ema21;
  double? prevEma9;
  double? prevEma21;

  final List<PaperPosition> openPositions = [];
  final List<String> logs = [];

  int closedTrades = 0;
  int winningTrades = 0;
  DateTime? lastEntryTime;

  void _addLog(String msg) {
    final now = TimeOfDay.now();
    final stamp =
        '${now.hour.toString().padLeft(2, '0')}:${now.minute.toString().padLeft(2, '0')}:${DateTime.now().second.toString().padLeft(2, '0')}';
    logs.insert(0, '[$stamp] $msg');
    if (logs.length > 60) {
      logs.removeLast();
    }
  }

  void toggleBot() {
    if (isRunning) {
      stopBot();
    } else {
      startBot();
    }
  }

  void startBot() {
    stopBot();
    final uri = Uri.parse('wss://stream.binance.com:9443/ws/btcusdt@trade');
    _channel = WebSocketChannel.connect(uri);
    setState(() {
      isRunning = true;
      _addLog('بدأ البوت (LONG/SHORT + تعدد صفقات + شارت)');
    });

    _sub = _channel!.stream.listen(
      (event) {
        final data = jsonDecode(event) as Map<String, dynamic>;
        final price = double.tryParse(data['p'].toString());
        if (price == null) return;
        _onPriceTick(price);
      },
      onError: (err) {
        setState(() {
          _addLog('خطأ WebSocket: $err');
        });
      },
      onDone: () {
        if (isRunning) {
          setState(() {
            isRunning = false;
            _addLog('انقطع اتصال WebSocket');
          });
        }
      },
    );
  }

  void stopBot() {
    _sub?.cancel();
    _sub = null;
    _channel?.sink.close();
    _channel = null;
    if (mounted) {
      setState(() {
        isRunning = false;
      });
    }
  }

  double _updateEma(double? prevEma, double price, int period) {
    if (prevEma == null) return price;
    final k = 2.0 / (period + 1.0);
    return (price * k) + (prevEma * (1.0 - k));
  }

  double _computeRsi(int period) {
    if (prices.length <= period) return 50.0;
    double gains = 0;
    double losses = 0;
    for (int i = prices.length - period; i < prices.length; i++) {
      final diff = prices[i] - prices[i - 1];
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

  double _volatilityPct() {
    if (prices.length < 20) return 0.005;
    final slice = prices.sublist(prices.length - 20);
    final mean = slice.reduce((a, b) => a + b) / slice.length;
    final variance =
        slice.map((p) => pow(p - mean, 2)).reduce((a, b) => a + b) / slice.length;
    return (sqrt(variance) / mean).clamp(0.0025, 0.015);
  }

  void _onPriceTick(double price) {
    prices.add(price);
    if (prices.length > 200) {
      prices.removeAt(0);
    }

    prevEma9 = ema9;
    prevEma21 = ema21;
    ema9 = _updateEma(ema9, price, 9);
    ema21 = _updateEma(ema21, price, 21);

    _evaluateOpenPositions(price);
    _tryOpenMarketAppropriateTrade(price);

    setState(() {
      lastPrice = price;
    });
  }

  void _evaluateOpenPositions(double price) {
    final remaining = <PaperPosition>[];
    for (final pos in openPositions) {
      bool hitSl = false;
      bool hitTp = false;
      double pnl = 0;

      if (pos.side == TradeSide.long) {
        hitSl = price <= pos.sl;
        hitTp = price >= pos.tp;
        if (hitSl || hitTp) {
          pnl = (price - pos.entryPrice) * pos.sizeBtc;
        }
      } else {
        hitSl = price >= pos.sl;
        hitTp = price <= pos.tp;
        if (hitSl || hitTp) {
          pnl = (pos.entryPrice - price) * pos.sizeBtc;
        }
      }

      if (hitSl || hitTp) {
        final exitFee = (price * pos.sizeBtc) * feeRate;
        final netPnl = pnl - exitFee;
        balanceUsdt += netPnl;
        closedTrades++;
        if (netPnl > 0) winningTrades++;

        final sideLabel = pos.side == TradeSide.long ? 'LONG' : 'SHORT';
        final reason = hitTp ? 'TP' : 'SL';
        _addLog(
          'إغلاق $sideLabel ($reason) @ ${price.toStringAsFixed(2)} | PnL: ${netPnl.toStringAsFixed(2)}',
        );
      } else {
        remaining.add(pos);
      }
    }
    openPositions
      ..clear()
      ..addAll(remaining);
  }

  bool _isMarketFitForSide(TradeSide side, double price) {
    if (prevEma9 == null || prevEma21 == null || ema9 == null || ema21 == null) {
      return false;
    }
    if (openPositions.length >= maxOpenPositions) return false;

    if (lastEntryTime != null &&
        DateTime.now().difference(lastEntryTime!) < minEntryCooldown) {
      return false;
    }

    // منع تكديس الصفقات عند نفس السعر بالضبط
    for (final pos in openPositions) {
      final diffPct = (price - pos.entryPrice).abs() / price;
      if (diffPct < minEntrySpacingPct) return false;
    }

    // فحص سقف المخاطرة الإجمالي المفتوح
    final currentRisk = openPositions.fold<double>(0, (sum, p) => sum + p.riskUsdt);
    final nextRisk = balanceUsdt * riskPerTradePct;
    if ((currentRisk + nextRisk) > balanceUsdt * maxTotalRiskPct) {
      return false;
    }

    // توازن الاتجاه: السماح بصفقتين في اتجاه واحد كحد أقصى
    final sameSideCount = openPositions.where((p) => p.side == side).length;
    if (sameSideCount >= 2) return false;

    final rsi = _computeRsi(14);
    final crossUp = prevEma9! <= prevEma21! && ema9! > ema21!;
    final crossDown = prevEma9! >= prevEma21! && ema9! < ema21!;

    final longSignal = (crossUp || (ema9! > ema21! && price > ema21!)) && rsi < 68;
    final shortSignal = (crossDown || (ema9! < ema21! && price < ema21!)) && rsi > 32;

    if (side == TradeSide.long && longSignal) return true;
    if (side == TradeSide.short && shortSignal) return true;
    return false;
  }

  void _tryOpenMarketAppropriateTrade(double price) {
    TradeSide? chosenSide;
    if (_isMarketFitForSide(TradeSide.long, price)) {
      chosenSide = TradeSide.long;
    } else if (_isMarketFitForSide(TradeSide.short, price)) {
      chosenSide = TradeSide.short;
    }

    if (chosenSide == null) return;

    final vol = _volatilityPct();
    final slDistance = max(price * vol, price * 0.002);
    final tpDistance = slDistance * 1.5;

    final riskUsdt = balanceUsdt * riskPerTradePct;
    final sizeBtc = (riskUsdt / slDistance).clamp(0.001, (balanceUsdt * 0.25) / price);
    final entryFee = (price * sizeBtc) * feeRate;

    if (balanceUsdt - entryFee <= 10) return;
    balanceUsdt -= entryFee;

    final sl = chosenSide == TradeSide.long ? price - slDistance : price + slDistance;
    final tp = chosenSide == TradeSide.long ? price + tpDistance : price - tpDistance;

    final pos = PaperPosition(
      id: DateTime.now().microsecondsSinceEpoch.toString(),
      side: chosenSide,
      entryPrice: price,
      sizeBtc: sizeBtc,
      sl: sl,
      tp: tp,
      riskUsdt: riskUsdt,
      openedAt: DateTime.now(),
    );

    openPositions.add(pos);
    lastEntryTime = DateTime.now();

    final sideLabel = chosenSide == TradeSide.long ? 'LONG' : 'SHORT';
    _addLog(
      'دخول $sideLabel @ ${price.toStringAsFixed(2)} | SL: ${sl.toStringAsFixed(2)} | TP: ${tp.toStringAsFixed(2)}',
    );
  }

  @override
  void dispose() {
    stopBot();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final winRate = closedTrades == 0 ? 0.0 : (winningTrades / closedTrades) * 100;
    final longCount = openPositions.where((p) => p.side == TradeSide.long).length;
    final shortCount = openPositions.where((p) => p.side == TradeSide.short).length;

    return Scaffold(
      appBar: AppBar(title: const Text('BTC/USDT Paper Scalper')),
      body: Padding(
        padding: const EdgeInsets.all(16),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            Text(
              'السعر اللحظي: ${lastPrice?.toStringAsFixed(2) ?? '...'} USDT',
              style: const TextStyle(fontSize: 22, fontWeight: FontWeight.bold),
            ),
            const SizedBox(height: 8),
            Text('الرصيد الوهمي: ${balanceUsdt.toStringAsFixed(2)} USDT'),
            Text(
              'الصفقات المغلقة: $closedTrades | نسبة النجاح: ${winRate.toStringAsFixed(1)}%',
            ),
            Text(
              'الصفقات المفتوحة: ${openPositions.length}/$maxOpenPositions (LONG: $longCount | SHORT: $shortCount)',
            ),
            const SizedBox(height: 12),
            ElevatedButton(
              onPressed: toggleBot,
              child: Text(isRunning ? 'إيقاف البوت' : 'تشغيل البوت التجريبي'),
            ),
            const SizedBox(height: 12),
            PriceLevelsChart(
              prices: prices,
              lastPrice: lastPrice,
              activePosition: openPositions.isNotEmpty ? openPositions.last : null,
            ),
            const SizedBox(height: 12),
            const Text('سجل التنفيذ الوهمي:', style: TextStyle(fontWeight: FontWeight.bold)),
            const SizedBox(height: 8),
            Expanded(
              child: ListView.builder(
                itemCount: logs.length,
                itemBuilder: (_, i) => Text(logs[i], style: const TextStyle(fontSize: 13)),
              ),
            ),
          ],
        ),
      ),
    );
  }
}

class PriceLevelsChart extends StatelessWidget {
  final List<double> prices;
  final double? lastPrice;
  final PaperPosition? activePosition;

  const PriceLevelsChart({
    super.key,
    required this.prices,
    required this.lastPrice,
    required this.activePosition,
  });

  @override
  Widget build(BuildContext context) {
    return Container(
      height: 210,
      padding: const EdgeInsets.all(8),
      decoration: BoxDecoration(
        color: const Color(0xFF12151C),
        borderRadius: BorderRadius.circular(10),
        border: Border.all(color: Colors.white12),
      ),
      child: CustomPaint(
        painter: _PriceLevelsPainter(
          prices: prices,
          lastPrice: lastPrice,
          pos: activePosition,
        ),
        child: Container(),
      ),
    );
  }
}

class _PriceLevelsPainter extends CustomPainter {
  final List<double> prices;
  final double? lastPrice;
  final PaperPosition? pos;

  _PriceLevelsPainter({
    required this.prices,
    required this.lastPrice,
    required this.pos,
  });

  @override
  void paint(Canvas canvas, Size size) {
    if (prices.length < 2) return;

    final values = <double>[...prices];
    if (lastPrice != null) values.add(lastPrice!);
    if (pos != null) {
      values.addAll([pos!.entryPrice, pos!.sl, pos!.tp]);
    }

    double minVal = values.reduce(min);
    double maxVal = values.reduce(max);
    if ((maxVal - minVal).abs() < 1e-6) {
      minVal -= 10;
      maxVal += 10;
    }
    final pad = (maxVal - minVal) * 0.12;
    minVal -= pad;
    maxVal += pad;

    double yFor(double price) {
      final ratio = (price - minVal) / (maxVal - minVal);
      return size.height * (1.0 - ratio.clamp(0.0, 1.0));
    }

    void drawLevel(double price, Color color, String label) {
      final y = yFor(price);
      final paint = Paint()
        ..color = color
        ..strokeWidth = 1.4;

      const dashWidth = 6.0;
      const dashSpace = 4.0;
      double x = 0;
      while (x < size.width - 65) {
        canvas.drawLine(
          Offset(x, y),
          Offset(min(x + dashWidth, size.width - 65), y),
          paint,
        );
        x += dashWidth + dashSpace;
      }

      final tp = TextPainter(
        text: TextSpan(
          text: '$label ${price.toStringAsFixed(0)}',
          style: TextStyle(color: color, fontSize: 10, fontWeight: FontWeight.bold),
        ),
        textDirection: TextDirection.ltr,
      )..layout();
      tp.paint(
        canvas,
        Offset(size.width - tp.width - 2, (y - 12).clamp(0, size.height - 14)),
      );
    }

    if (pos != null) {
      drawLevel(pos!.tp, Colors.greenAccent, 'TP');
      drawLevel(
        pos!.entryPrice,
        Colors.lightBlueAccent,
        pos!.side == TradeSide.long ? 'L-ENT' : 'S-ENT',
      );
      drawLevel(pos!.sl, Colors.redAccent, 'SL');
    }

    final linePaint = Paint()
      ..color = Colors.amber
      ..strokeWidth = 2.0
      ..style = PaintingStyle.stroke;

    final path = Path();
    final visible = prices.length > 90 ? prices.sublist(prices.length - 90) : prices;
    for (int i = 0; i < visible.length; i++) {
      final x = (i / (visible.length - 1)) * (size.width - 68);
      final y = yFor(visible[i]);
      if (i == 0) {
        path.moveTo(x, y);
      } else {
        path.lineTo(x, y);
      }
    }
    canvas.drawPath(path, linePaint);
  }

  @override
  bool shouldRepaint(covariant _PriceLevelsPainter oldDelegate) => true;
}
