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
  final int openTimeMs;
  double open;
  double high;
  double low;
  double close;

  Candle({
    required this.openTimeMs,
    required this.open,
    required this.high,
    required this.low,
    required this.close,
  });
}

class PaperPosition {
  final String id;
  final TradeSide side;
  final double entryPrice;
  double sizeBtc;
  final double sl;
  final double tp;
  double riskUsdt;
  final DateTime openedAt;
  final int entryCandleTimeMs;

  PaperPosition({
    required this.id,
    required this.side,
    required this.entryPrice,
    required this.sizeBtc,
    required this.sl,
    required this.tp,
    required this.riskUsdt,
    required this.openedAt,
    required this.entryCandleTimeMs,
  });

  double unrealizedPnl(double currentPrice) {
    if (side == TradeSide.long) {
      return (currentPrice - entryPrice) * sizeBtc;
    }
    return (entryPrice - currentPrice) * sizeBtc;
  }

  double unrealizedPct(double currentPrice) {
    if (entryPrice == 0) return 0;
    if (side == TradeSide.long) {
      return ((currentPrice - entryPrice) / entryPrice) * 100;
    }
    return ((entryPrice - currentPrice) / entryPrice) * 100;
  }
}

class ScalperHomePage extends StatefulWidget {
  const ScalperHomePage({super.key});

  @override
  State<ScalperHomePage> createState() => _ScalperHomePageState();
}

class _ScalperHomePageState extends State<ScalperHomePage> {
  WebSocketChannel? _klineChannel;
  WebSocketChannel? _tradeChannel;
  StreamSubscription? _klineSub;
  StreamSubscription? _tradeSub;

  bool isRunning = false;
  double? lastPrice;
  double balanceUsdt = 1000.0;

  static const int maxOpenPositions = 3;
  static const double riskPerTradePct = 0.015;
  static const double maxTotalRiskPct = 0.045;
  static const double feeRate = 0.0005;
  static const double minEntrySpacingPct = 0.0025;
  static const Duration minEntryCooldown = Duration(seconds: 45);

  final List<Candle> candles = [];
  final List<double> prices = [];
  String? selectedPositionId;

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
    if (logs.length > 80) {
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

    final tradeUri = Uri.parse('wss://stream.binance.com:9443/ws/btcusdt@trade');
    final klineUri = Uri.parse('wss://stream.binance.com:9443/ws/btcusdt@kline_1m');

    _tradeChannel = WebSocketChannel.connect(tradeUri);
    _klineChannel = WebSocketChannel.connect(klineUri);

    setState(() {
      isRunning = true;
      _addLog('تشغيل البوت: شموع 1m + LONG/SHORT + إغلاق جزئي');
    });

    _tradeSub = _tradeChannel!.stream.listen(
      (event) {
        final data = jsonDecode(event) as Map<String, dynamic>;
        final price = double.tryParse(data['p'].toString());
        if (price == null) return;
        _onPriceTick(price);
      },
      onError: (err) {
        if (!mounted) return;
        setState(() => _addLog('خطأ Trade WS: $err'));
      },
    );

    _klineSub = _klineChannel!.stream.listen(
      (event) {
        final data = jsonDecode(event) as Map<String, dynamic>;
        final k = data['k'] as Map<String, dynamic>?;
        if (k == null) return;

        final openTime = (k['t'] as num).toInt();
        final open = double.tryParse(k['o'].toString()) ?? 0;
        final high = double.tryParse(k['h'].toString()) ?? 0;
        final low = double.tryParse(k['l'].toString()) ?? 0;
        final close = double.tryParse(k['c'].toString()) ?? 0;

        _upsertCandle(Candle(
          openTimeMs: openTime,
          open: open,
          high: high,
          low: low,
          close: close,
        ));
      },
      onError: (err) {
        if (!mounted) return;
        setState(() => _addLog('خطأ Kline WS: $err'));
      },
    );
  }

  void _upsertCandle(Candle incoming) {
    if (candles.isEmpty) {
      candles.add(incoming);
    } else if (candles.last.openTimeMs == incoming.openTimeMs) {
      candles[candles.length - 1] = incoming;
    } else if (incoming.openTimeMs > candles.last.openTimeMs) {
      candles.add(incoming);
      if (candles.length > 80) {
        candles.removeAt(0);
      }
    }
    if (mounted) setState(() {});
  }

  void _updateSyntheticCandle(double price) {
    final nowMinute = (DateTime.now().millisecondsSinceEpoch ~/ 60000) * 60000;
    if (candles.isEmpty || candles.last.openTimeMs != nowMinute) {
      candles.add(Candle(
        openTimeMs: nowMinute,
        open: price,
        high: price,
        low: price,
        close: price,
      ));
      if (candles.length > 80) {
        candles.removeAt(0);
      }
    } else {
      final c = candles.last;
      c.high = max(c.high, price);
      c.low = min(c.low, price);
      c.close = price;
    }
  }

  void stopBot() {
    _tradeSub?.cancel();
    _klineSub?.cancel();
    _tradeSub = null;
    _klineSub = null;
    _tradeChannel?.sink.close();
    _klineChannel?.sink.close();
    _tradeChannel = null;
    _klineChannel = null;
    if (mounted) {
      setState(() => isRunning = false);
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

    if (_klineSub == null || candles.isEmpty) {
      _updateSyntheticCandle(price);
    } else {
      final c = candles.last;
      c.high = max(c.high, price);
      c.low = min(c.low, price);
      c.close = price;
    }

    prevEma9 = ema9;
    prevEma21 = ema21;
    ema9 = _updateEma(ema9, price, 9);
    ema21 = _updateEma(ema21, price, 21);

    _evaluateOpenPositions(price);
    _tryOpenMarketAppropriateTrade(price);

    if (mounted) {
      setState(() {
        lastPrice = price;
        if (openPositions.isNotEmpty &&
            !openPositions.any((p) => p.id == selectedPositionId)) {
          selectedPositionId = openPositions.last.id;
        }
      });
    }
  }

  void _evaluateOpenPositions(double price) {
    final toClose = <PaperPosition>[];
    for (final pos in openPositions) {
      final hitSl = pos.side == TradeSide.long ? price <= pos.sl : price >= pos.sl;
      final hitTp = pos.side == TradeSide.long ? price >= pos.tp : price <= pos.tp;
      if (hitSl || hitTp) {
        toClose.add(pos);
      }
    }
    for (final pos in toClose) {
      _closePosition(pos, price, fraction: 1.0, reason: 'SL/TP');
    }
  }

  void _closePosition(
    PaperPosition pos,
    double price, {
    required double fraction,
    required String reason,
  }) {
    final index = openPositions.indexWhere((p) => p.id == pos.id);
    if (index == -1) return;

    final clampedFrac = fraction.clamp(0.05, 1.0);
    final closedSize = pos.sizeBtc * clampedFrac;
    final grossPnl = pos.side == TradeSide.long
        ? (price - pos.entryPrice) * closedSize
        : (pos.entryPrice - price) * closedSize;
    final fee = (price * closedSize) * feeRate;
    final netPnl = grossPnl - fee;

    balanceUsdt += netPnl;
    final sideLabel = pos.side == TradeSide.long ? 'LONG' : 'SHORT';
    final pctLabel = (clampedFrac * 100).toStringAsFixed(0);

    if (clampedFrac >= 0.999) {
      openPositions.removeAt(index);
      closedTrades++;
      if (netPnl > 0) winningTrades++;
      _addLog(
        'إغلاق كامل $sideLabel ($reason) @ ${price.toStringAsFixed(2)} | PnL: ${netPnl >= 0 ? '+' : ''}${netPnl.toStringAsFixed(2)}',
      );
      if (selectedPositionId == pos.id) {
        selectedPositionId = openPositions.isNotEmpty ? openPositions.last.id : null;
      }
    } else {
      pos.sizeBtc = (pos.sizeBtc - closedSize).clamp(0.0, double.infinity);
      pos.riskUsdt = (pos.riskUsdt * (1 - clampedFrac)).clamp(0.0, double.infinity);
      _addLog(
        'إغلاق جزئي $pctLabel% لـ $sideLabel @ ${price.toStringAsFixed(2)} | PnL: ${netPnl >= 0 ? '+' : ''}${netPnl.toStringAsFixed(2)}',
      );
    }

    if (mounted) setState(() {});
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

    for (final pos in openPositions) {
      final diffPct = (price - pos.entryPrice).abs() / price;
      if (diffPct < minEntrySpacingPct) return false;
    }

    final currentRisk = openPositions.fold<double>(0, (sum, p) => sum + p.riskUsdt);
    final nextRisk = balanceUsdt * riskPerTradePct;
    if ((currentRisk + nextRisk) > balanceUsdt * maxTotalRiskPct) {
      return false;
    }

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
    final candleTime = candles.isNotEmpty
        ? candles.last.openTimeMs
        : (DateTime.now().millisecondsSinceEpoch ~/ 60000) * 60000;

    final pos = PaperPosition(
      id: DateTime.now().microsecondsSinceEpoch.toString(),
      side: chosenSide,
      entryPrice: price,
      sizeBtc: sizeBtc,
      sl: sl,
      tp: tp,
      riskUsdt: riskUsdt,
      openedAt: DateTime.now(),
      entryCandleTimeMs: candleTime,
    );

    openPositions.add(pos);
    selectedPositionId = pos.id;
    lastEntryTime = DateTime.now();

    final label = chosenSide == TradeSide.long ? 'LONG' : 'SHORT';
    _addLog('دخول $label @ ${price.toStringAsFixed(2)}');
  }

  @override
  void dispose() {
    stopBot();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final activePrice = lastPrice ?? (candles.isNotEmpty ? candles.last.close : 0.0);
    final winRate = closedTrades == 0 ? 0.0 : (winningTrades / closedTrades) * 100;
    final totalFloatingPnl = openPositions.fold<double>(
      0,
      (sum, p) => sum + (lastPrice == null ? 0 : p.unrealizedPnl(lastPrice!)),
    );

    PaperPosition? activePos;
    if (openPositions.isNotEmpty) {
      activePos = openPositions.firstWhere(
        (p) => p.id == selectedPositionId,
        orElse: () => openPositions.last,
      );
    }

    return Scaffold(
      appBar: AppBar(
        backgroundColor: const Color(0xFF111622),
        title: const Text('BTC/USDT Pro Paper Scalper'),
        actions: [
          Padding(
            padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 14),
            child: Row(
              children: [
                Icon(
                  Icons.circle,
                  size: 10,
                  color: isRunning ? const Color(0xFF22C55E) : Colors.grey,
                ),
                const SizedBox(width: 6),
                Text(isRunning ? 'LIVE' : 'OFF'),
              ],
            ),
          ),
        ],
      ),
      body: ListView(
        padding: const EdgeInsets.all(14),
        children: [
          _buildTopStatsCard(winRate, totalFloatingPnl),
          const SizedBox(height: 12),
          SizedBox(
            height: 46,
            child: ElevatedButton.icon(
              style: ElevatedButton.styleFrom(
                backgroundColor: isRunning
                    ? const Color(0xFF7F1D1D)
                    : const Color(0xFF15803D),
                foregroundColor: Colors.white,
                shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(12)),
              ),
              onPressed: toggleBot,
              icon: Icon(isRunning ? Icons.stop : Icons.play_arrow),
              label: Text(
                isRunning ? 'إيقاف البوت' : 'تشغيل البوت التجريبي',
                style: const TextStyle(fontWeight: FontWeight.bold, fontSize: 15),
              ),
            ),
          ),
          const SizedBox(height: 12),
          CandlestickLevelsChart(
            candles: candles,
            lastPrice: lastPrice,
            activePosition: activePos,
          ),
          const SizedBox(height: 14),
          const Text(
            'الصفقات المفتوحة',
            style: TextStyle(fontSize: 16, fontWeight: FontWeight.bold),
          ),
          const SizedBox(height: 8),
          if (openPositions.isEmpty)
            Container(
              padding: const EdgeInsets.all(16),
              decoration: BoxDecoration(
                color: const Color(0xFF131926),
                borderRadius: BorderRadius.circular(12),
                border: Border.all(color: Colors.white10),
              ),
              child: const Text(
                'لا توجد صفقات مفتوحة حالياً — بانتظار إشارة LONG أو SHORT.',
                style: TextStyle(color: Colors.white60),
              ),
            )
          else
            ...openPositions.map(
              (pos) => _buildPositionCard(pos, activePrice, pos.id == activePos?.id),
            ),
          const SizedBox(height: 14),
          const Text(
            'سجل التنفيذ',
            style: TextStyle(fontSize: 15, fontWeight: FontWeight.bold),
          ),
          const SizedBox(height: 6),
          Container(
            height: 160,
            padding: const EdgeInsets.all(10),
            decoration: BoxDecoration(
              color: const Color(0xFF101520),
              borderRadius: BorderRadius.circular(12),
              border: Border.all(color: Colors.white10),
            ),
            child: ListView.builder(
              itemCount: logs.length,
              itemBuilder: (_, i) => Padding(
                padding: const EdgeInsets.symmetric(vertical: 2),
                child: Text(logs[i], style: const TextStyle(fontSize: 12, color: Colors.white70)),
              ),
            ),
          ),
        ],
      ),
    );
  }

  Widget _buildTopStatsCard(double winRate, double floatingPnl) {
    final pnlColor = floatingPnl >= 0 ? const Color(0xFF22C55E) : const Color(0xFFEF4444);
    final pnlSign = floatingPnl >= 0 ? '+' : '';

    return Container(
      padding: const EdgeInsets.all(14),
      decoration: BoxDecoration(
        gradient: const LinearGradient(
          colors: [Color(0xFF162033), Color(0xFF101622)],
          begin: Alignment.topLeft,
          end: Alignment.bottomRight,
        ),
        borderRadius: BorderRadius.circular(14),
        border: Border.all(color: Colors.white12),
      ),
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          Row(
            mainAxisAlignment: MainAxisAlignment.spaceBetween,
            children: [
              const Text('BTC/USDT', style: TextStyle(color: Colors.white60, fontSize: 13)),
              Text(
                'العائم: $pnlSign${floatingPnl.toStringAsFixed(2)} USDT',
                style: TextStyle(color: pnlColor, fontWeight: FontWeight.bold, fontSize: 13),
              ),
            ],
          ),
          const SizedBox(height: 4),
          Text(
            lastPrice == null ? '... USDT' : '${lastPrice!.toStringAsFixed(2)} USDT',
            style: const TextStyle(fontSize: 26, fontWeight: FontWeight.bold),
          ),
          const SizedBox(height: 10),
          Row(
            mainAxisAlignment: MainAxisAlignment.spaceBetween,
            children: [
              Text('الرصيد: ${balanceUsdt.toStringAsFixed(2)}'),
              Text('مغلقة: $closedTrades'),
              Text('النجاح: ${winRate.toStringAsFixed(1)}%'),
            ],
          ),
        ],
      ),
    );
  }

  Widget _buildPositionCard(PaperPosition pos, double currentPrice, bool isSelected) {
    final pct = pos.unrealizedPct(currentPrice);
    final isProfit = pct >= 0;
    final color = isProfit ? const Color(0xFF22C55E) : const Color(0xFFEF4444);
    final sign = isProfit ? '+' : '';
    final sideText = pos.side == TradeSide.long ? 'LONG' : 'SHORT';
    final sideColor = pos.side == TradeSide.long ? const Color(0xFF38BDF8) : const Color(0xFFF59E0B);

    return GestureDetector(
      onTap: () => setState(() => selectedPositionId = pos.id),
      child: Container(
        margin: const EdgeInsets.only(bottom: 10),
        padding: const EdgeInsets.all(12),
        decoration: BoxDecoration(
          color: const Color(0xFF131926),
          borderRadius: BorderRadius.circular(14),
          border: Border.all(
            color: isSelected ? const Color(0xFF38BDF8) : Colors.white12,
            width: isSelected ? 1.6 : 1,
          ),
        ),
        child: Column(
          children: [
            Row(
              children: [
                Container(
                  padding: const EdgeInsets.symmetric(horizontal: 8, vertical: 3),
                  decoration: BoxDecoration(
                    color: sideColor.withOpacity(0.18),
                    borderRadius: BorderRadius.circular(6),
                  ),
                  child: Text(
                    sideText,
                    style: TextStyle(color: sideColor, fontWeight: FontWeight.bold, fontSize: 12),
                  ),
                ),
                const SizedBox(width: 8),
                Text(
                  'دخول ${pos.entryPrice.toStringAsFixed(1)}',
                  style: const TextStyle(fontSize: 13, color: Colors.white70),
                ),
                const Spacer(),
                Text(
                  '$sign${pct.toStringAsFixed(2)}%',
                  style: TextStyle(color: color, fontWeight: FontWeight.bold, fontSize: 16),
                ),
              ],
            ),
            const SizedBox(height: 8),
            Row(
              mainAxisAlignment: MainAxisAlignment.spaceBetween,
              children: [
                Text('SL: ${pos.sl.toStringAsFixed(1)}', style: const TextStyle(color: Color(0xFFEF4444), fontSize: 12)),
                Text('TP: ${pos.tp.toStringAsFixed(1)}', style: const TextStyle(color: Color(0xFF22C55E), fontSize: 12)),
                Text('حجم: ${pos.sizeBtc.toStringAsFixed(4)}', style: const TextStyle(color: Colors.white60, fontSize: 12)),
              ],
            ),
            const SizedBox(height: 10),
            Row(
              children: [
                Expanded(
                  child: ElevatedButton(
                    style: ElevatedButton.styleFrom(
                      backgroundColor: const Color(0xFF991B1B),
                      foregroundColor: Colors.white,
                      padding: const EdgeInsets.symmetric(vertical: 8),
                    ),
                    onPressed: () => _closePosition(pos, currentPrice, fraction: 1.0, reason: 'يدوي'),
                    child: const Text('إنهاء الصفقة', style: TextStyle(fontWeight: FontWeight.bold)),
                  ),
                ),
              ],
            ),
            const SizedBox(height: 8),
            Row(
              children: [25, 50, 75].map((percent) {
                return Expanded(
                  child: Padding(
                    padding: EdgeInsets.only(right: percent == 75 ? 0 : 6),
                    child: OutlinedButton(
                      style: OutlinedButton.styleFrom(
                        side: const BorderSide(color: Colors.white24),
                        padding: const EdgeInsets.symmetric(vertical: 6),
                      ),
                      onPressed: () => _closePosition(
                        pos,
                        currentPrice,
                        fraction: percent / 100.0,
                        reason: 'جزئي',
                      ),
                      child: Text('إغلاق $percent%', style: const TextStyle(fontSize: 12)),
                    ),
                  ),
                );
              }).toList(),
            ),
          ],
        ),
      ),
    );
  }
}

class CandlestickLevelsChart extends StatelessWidget {
  final List<Candle> candles;
  final double? lastPrice;
  final PaperPosition? activePosition;

  const CandlestickLevelsChart({
    super.key,
    required this.candles,
    required this.lastPrice,
    required this.activePosition,
  });

  @override
  Widget build(BuildContext context) {
    return Container(
      height: 270,
      padding: const EdgeInsets.all(8),
      decoration: BoxDecoration(
        color: const Color(0xFF0F141F),
        borderRadius: BorderRadius.circular(14),
        border: Border.all(color: Colors.white12),
      ),
      child: candles.length < 2
          ? const Center(child: Text('جاري جمع بيانات الشموع...', style: TextStyle(color: Colors.white54)))
          : CustomPaint(
              painter: _CandlestickLevelsPainter(
                candles: candles,
                lastPrice: lastPrice,
                pos: activePosition,
              ),
              child: Container(),
            ),
    );
  }
}

class _CandlestickLevelsPainter extends CustomPainter {
  final List<Candle> candles;
  final double? lastPrice;
  final PaperPosition? pos;

  _CandlestickLevelsPainter({
    required this.candles,
    required this.lastPrice,
    required this.pos,
  });

  @override
  void paint(Canvas canvas, Size size) {
    final visible = candles.length > 45 ? candles.sublist(candles.length - 45) : candles;
    final chartWidth = max(10.0, size.width - 74);

    final vals = <double>[];
    for (final c in visible) {
      vals.add(c.high);
      vals.add(c.low);
    }
    if (lastPrice != null) vals.add(lastPrice!);
    if (pos != null) {
      vals.addAll([pos!.entryPrice, pos!.sl, pos!.tp]);
    }

    double minP = vals.reduce(min);
    double maxP = vals.reduce(max);
    if ((maxP - minP).abs() < 1e-6) {
      minP -= 20;
      maxP += 20;
    }
    final pad = (maxP - minP) * 0.1;
    minP -= pad;
    maxP += pad;

    double yOf(double price) {
      final t = (price - minP) / (maxP - minP);
      return size.height * (1.0 - t.clamp(0.0, 1.0));
    }

    final stepX = chartWidth / visible.length;
    final candleWidth = max(2.5, stepX * 0.65);

    for (int i = 0; i < visible.length; i++) {
      final c = visible[i];
      final x = i * stepX + stepX / 2;
      final bullish = c.close >= c.open;
      final color = bullish ? const Color(0xFF22C55E) : const Color(0xFFEF4444);

      canvas.drawLine(
        Offset(x, yOf(c.high)),
        Offset(x, yOf(c.low)),
        Paint()..color = color..strokeWidth = 1.2,
      );

      final topY = min(yOf(c.open), yOf(c.close));
      final bodyH = max(2.0, (yOf(c.open) - yOf(c.close)).abs());
      canvas.drawRect(
        Rect.fromLTWH(x - candleWidth / 2, topY, candleWidth, bodyH),
        Paint()..color = color,
      );
    }

    void drawHorizontalLevel(double price, Color color, String tag) {
      final y = yOf(price);
      final paint = Paint()..color = color..strokeWidth = 1.4;
      double x = 0;
      while (x < chartWidth) {
        canvas.drawLine(Offset(x, y), Offset(min(x + 7, chartWidth), y), paint);
        x += 11;
      }
      final tp = TextPainter(
        text: TextSpan(
          text: '$tag ${price.toStringAsFixed(0)}',
          style: TextStyle(color: color, fontSize: 10, fontWeight: FontWeight.bold),
        ),
        textDirection: TextDirection.ltr,
      )..layout();
      tp.paint(canvas, Offset(chartWidth + 4, (y - 7).clamp(0, size.height - 14)));
    }

    if (pos != null) {
      drawHorizontalLevel(pos!.tp, const Color(0xFF22C55E), 'TP');
      drawHorizontalLevel(pos!.sl, const Color(0xFFEF4444), 'SL');

      int entryIdx = visible.indexWhere((c) => c.openTimeMs >= pos!.entryCandleTimeMs);
      if (entryIdx == -1) entryIdx = visible.length - 1;
      final entryX = entryIdx * stepX + stepX / 2;
      final entryY = yOf(pos!.entryPrice);

      canvas.drawCircle(Offset(entryX, entryY), 6.5, Paint()..color = const Color(0xFF38BDF8));
      canvas.drawCircle(
        Offset(entryX, entryY),
        6.5,
        Paint()..color = Colors.white..style = PaintingStyle.stroke..strokeWidth = 1.5,
      );

      final labelPainter = TextPainter(
        text: TextSpan(
          text: 'ENT ${pos!.entryPrice.toStringAsFixed(1)}',
          style: const TextStyle(
            backgroundColor: Color(0xCC0F172A),
            color: Color(0xFF38BDF8),
            fontSize: 10,
            fontWeight: FontWeight.bold,
          ),
        ),
        textDirection: TextDirection.ltr,
      )..layout();
      labelPainter.paint(
        canvas,
        Offset(
          (entryX + 9).clamp(0, max(0.0, chartWidth - labelPainter.width)),
          (entryY - 18).clamp(0, size.height - 16),
        ),
      );
    }
  }

  @override
  bool shouldRepaint(covariant _CandlestickLevelsPainter oldDelegate) => true;
}
