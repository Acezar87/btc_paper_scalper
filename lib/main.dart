import 'dart:async';
import 'dart:convert';
import 'dart:math';
import 'package:flutter/material.dart';
import 'package:shared_preferences/shared_preferences.dart';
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

class TradeHistoryRecord {
  final String id;
  final TradeSide side;
  final double entryPrice;
  final double exitPrice;
  final double sizeBtc;
  final double pnlUsdt;
  final double pnlPct;
  final String closeType; // TP, SL, يدوي, جزئي 25%...
  final DateTime closedAt;

  TradeHistoryRecord({
    required this.id,
    required this.side,
    required this.entryPrice,
    required this.exitPrice,
    required this.sizeBtc,
    required this.pnlUsdt,
    required this.pnlPct,
    required this.closeType,
    required this.closedAt,
  });

  Map<String, dynamic> toJson() => {
        'id': id,
        'side': side.name,
        'entryPrice': entryPrice,
        'exitPrice': exitPrice,
        'sizeBtc': sizeBtc,
        'pnlUsdt': pnlUsdt,
        'pnlPct': pnlPct,
        'closeType': closeType,
        'closedAt': closedAt.toIso8601String(),
      };

  factory TradeHistoryRecord.fromJson(Map<String, dynamic> json) {
    return TradeHistoryRecord(
      id: json['id']?.toString() ?? '',
      side: json['side'] == 'short' ? TradeSide.short : TradeSide.long,
      entryPrice: (json['entryPrice'] as num?)?.toDouble() ?? 0,
      exitPrice: (json['exitPrice'] as num?)?.toDouble() ?? 0,
      sizeBtc: (json['sizeBtc'] as num?)?.toDouble() ?? 0,
      pnlUsdt: (json['pnlUsdt'] as num?)?.toDouble() ?? 0,
      pnlPct: (json['pnlPct'] as num?)?.toDouble() ?? 0,
      closeType: json['closeType']?.toString() ?? 'إغلاق',
      closedAt: DateTime.tryParse(json['closedAt']?.toString() ?? '') ?? DateTime.now(),
    );
  }
}

class ScalperHomePage extends StatefulWidget {
  const ScalperHomePage({super.key});

  @override
  State<ScalperHomePage> createState() => _ScalperHomePageState();
}

class _ScalperHomePageState extends State<ScalperHomePage> {
  static const String _prefsBalanceKey = 'paper_balance_usdt';
  static const String _prefsClosedKey = 'paper_closed_trades';
  static const String _prefsWinsKey = 'paper_winning_trades';
  static const String _prefsHistoryKey = 'paper_trade_history';

  WebSocketChannel? _klineChannel;
  WebSocketChannel? _tradeChannel;
  StreamSubscription? _klineSub;
  StreamSubscription? _tradeSub;

  int currentTab = 0; // 0 = التداول، 1 = تاريخ الصفقات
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
  final List<TradeHistoryRecord> tradeHistory = [];

  int closedTrades = 0;
  int winningTrades = 0;
  DateTime? lastEntryTime;

  @override
  void initState() {
    super.initState();
    _loadPersistedData();
  }

  Future<void> _loadPersistedData() async {
    final prefs = await SharedPreferences.getInstance();
    final savedBalance = prefs.getDouble(_prefsBalanceKey);
    final savedClosed = prefs.getInt(_prefsClosedKey);
    final savedWins = prefs.getInt(_prefsWinsKey);
    final rawHistory = prefs.getStringList(_prefsHistoryKey) ?? [];

    final loadedHistory = <TradeHistoryRecord>[];
    for (final item in rawHistory) {
      try {
        loadedHistory.add(
          TradeHistoryRecord.fromJson(jsonDecode(item) as Map<String, dynamic>),
        );
      } catch (_) {}
    }

    if (!mounted) return;
    setState(() {
      if (savedBalance != null) balanceUsdt = savedBalance;
      if (savedClosed != null) closedTrades = savedClosed;
      if (savedWins != null) winningTrades = savedWins;
      tradeHistory
        ..clear()
        ..addAll(loadedHistory);
    });
  }

  Future<void> _savePersistedData() async {
    final prefs = await SharedPreferences.getInstance();
    await prefs.setDouble(_prefsBalanceKey, balanceUsdt);
    await prefs.setInt(_prefsClosedKey, closedTrades);
    await prefs.setInt(_prefsWinsKey, winningTrades);
    final encoded = tradeHistory.take(300).map((e) => jsonEncode(e.toJson())).toList();
    await prefs.setStringList(_prefsHistoryKey, encoded);
  }

  Future<void> _confirmResetWallet() async {
    final result = await showDialog<bool>(
      context: context,
      builder: (ctx) => AlertDialog(
        backgroundColor: const Color(0xFF151C2B),
        title: const Text('تصفير المحفظة'),
        content: const Text(
          'سيتم إرجاع الرصيد إلى 1000.00 USDT وإغلاق الصفقات المفتوحة وتصفير العدادات. هل تريد المتابعة؟',
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx, false),
            child: const Text('إلغاء'),
          ),
          ElevatedButton(
            style: ElevatedButton.styleFrom(backgroundColor: const Color(0xFF991B1B)),
            onPressed: () => Navigator.pop(ctx, true),
            child: const Text('تصفير'),
          ),
        ],
      ),
    );

    if (result != true) return;
    setState(() {
      balanceUsdt = 1000.0;
      closedTrades = 0;
      winningTrades = 0;
      openPositions.clear();
      selectedPositionId = null;
      lastEntryTime = null;
    });
    await _savePersistedData();
  }

  Future<void> _confirmClearHistory() async {
    final result = await showDialog<bool>(
      context: context,
      builder: (ctx) => AlertDialog(
        backgroundColor: const Color(0xFF151C2B),
        title: const Text('مسح سجل التاريخ'),
        content: const Text('سيتم حذف جميع العمليات المسجلة في تاريخ الصفقات نهائياً.'),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx, false),
            child: const Text('إلغاء'),
          ),
          ElevatedButton(
            style: ElevatedButton.styleFrom(backgroundColor: const Color(0xFF991B1B)),
            onPressed: () => Navigator.pop(ctx, true),
            child: const Text('مسح الكل'),
          ),
        ],
      ),
    );

    if (result != true) return;
    setState(() {
      tradeHistory.clear();
      closedTrades = 0;
      winningTrades = 0;
    });
    await _savePersistedData();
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

    setState(() => isRunning = true);

    _tradeSub = _tradeChannel!.stream.listen((event) {
      final data = jsonDecode(event) as Map<String, dynamic>;
      final price = double.tryParse(data['p'].toString());
      if (price == null) return;
      _onPriceTick(price);
    });

    _klineSub = _klineChannel!.stream.listen((event) {
      final data = jsonDecode(event) as Map<String, dynamic>;
      final k = data['k'] as Map<String, dynamic>?;
      if (k == null) return;

      _upsertCandle(Candle(
        openTimeMs: (k['t'] as num).toInt(),
        open: double.tryParse(k['o'].toString()) ?? 0,
        high: double.tryParse(k['h'].toString()) ?? 0,
        low: double.tryParse(k['l'].toString()) ?? 0,
        close: double.tryParse(k['c'].toString()) ?? 0,
      ));
    });
  }

  void _upsertCandle(Candle incoming) {
    if (candles.isEmpty) {
      candles.add(incoming);
    } else if (candles.last.openTimeMs == incoming.openTimeMs) {
      candles[candles.length - 1] = incoming;
    } else if (incoming.openTimeMs > candles.last.openTimeMs) {
      candles.add(incoming);
      if (candles.length > 80) candles.removeAt(0);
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
      if (candles.length > 80) candles.removeAt(0);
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
    if (mounted) setState(() => isRunning = false);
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
    if (prices.length > 200) prices.removeAt(0);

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
      final reason = pos.side == TradeSide.long
          ? (price >= pos.tp ? 'TP' : 'SL')
          : (price <= pos.tp ? 'TP' : 'SL');
      _closePosition(pos, price, fraction: 1.0, reason: reason);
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
    final pct = pos.entryPrice == 0
        ? 0.0
        : (pos.side == TradeSide.long
            ? ((price - pos.entryPrice) / pos.entryPrice) * 100
            : ((pos.entryPrice - price) / pos.entryPrice) * 100);

    balanceUsdt += netPnl;
    final pctLabel = (clampedFrac * 100).toStringAsFixed(0);

    tradeHistory.insert(
      0,
      TradeHistoryRecord(
        id: '${pos.id}_${DateTime.now().microsecondsSinceEpoch}',
        side: pos.side,
        entryPrice: pos.entryPrice,
        exitPrice: price,
        sizeBtc: closedSize,
        pnlUsdt: netPnl,
        pnlPct: pct,
        closeType: clampedFrac >= 0.999 ? reason : 'جزئي $pctLabel%',
        closedAt: DateTime.now(),
      ),
    );

    if (clampedFrac >= 0.999) {
      openPositions.removeAt(index);
      closedTrades++;
      if (netPnl > 0) winningTrades++;
      if (selectedPositionId == pos.id) {
        selectedPositionId = openPositions.isNotEmpty ? openPositions.last.id : null;
      }
    } else {
      pos.sizeBtc = (pos.sizeBtc - closedSize).clamp(0.0, double.infinity);
      pos.riskUsdt = (pos.riskUsdt * (1 - clampedFrac)).clamp(0.0, double.infinity);
    }

    _savePersistedData();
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
      if ((price - pos.entryPrice).abs() / price < minEntrySpacingPct) return false;
    }
    final currentRisk = openPositions.fold<double>(0, (sum, p) => sum + p.riskUsdt);
    final nextRisk = balanceUsdt * riskPerTradePct;
    if ((currentRisk + nextRisk) > balanceUsdt * maxTotalRiskPct) return false;

    final sameSideCount = openPositions.where((p) => p.side == side).length;
    if (sameSideCount >= 2) return false;

    final rsi = _computeRsi(14);
    final crossUp = prevEma9! <= prevEma21! && ema9! > ema21!;
    final crossDown = prevEma9! >= prevEma21! && ema9! < ema21!;

    final longSignal = (crossUp || (ema9! > ema21! && price > ema21!)) && rsi < 68;
    final shortSignal = (crossDown || (ema9! < ema21! && price < ema21!)) && rsi > 32;

    return (side == TradeSide.long && longSignal) ||
        (side == TradeSide.short && shortSignal);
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
    _savePersistedData();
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
        title: Text(currentTab == 0 ? 'BTC/USDT Scalper' : 'تاريخ الصفقات'),
        actions: [
          if (currentTab == 0)
            IconButton(
              tooltip: 'تصفير المحفظة',
              onPressed: _confirmResetWallet,
              icon: const Icon(Icons.restart_alt, color: Color(0xFFF59E0B)),
            )
          else
            IconButton(
              tooltip: 'مسح سجل التاريخ',
              onPressed: tradeHistory.isEmpty ? null : _confirmClearHistory,
              icon: const Icon(Icons.delete_outline, color: Color(0xFFEF4444)),
            ),
          Padding(
            padding: const EdgeInsets.only(right: 12, left: 4),
            child: Row(
              children: [
                Icon(
                  Icons.circle,
                  size: 10,
                  color: isRunning ? const Color(0xFF22C55E) : Colors.grey,
                ),
                const SizedBox(width: 5),
                Text(isRunning ? 'LIVE' : 'OFF', style: const TextStyle(fontSize: 12)),
              ],
            ),
          ),
        ],
      ),
      body: currentTab == 0
          ? _buildTradingTab(activePrice, winRate, totalFloatingPnl, activePos)
          : _buildHistoryTab(),
      bottomNavigationBar: BottomNavigationBar(
        currentIndex: currentTab,
        backgroundColor: const Color(0xFF111622),
        selectedItemColor: const Color(0xFF38BDF8),
        unselectedItemColor: Colors.white54,
        onTap: (idx) => setState(() => currentTab = idx),
        items: const [
          BottomNavigationBarItem(icon: Icon(Icons.candlestick_chart), label: 'التداول'),
          BottomNavigationBarItem(icon: Icon(Icons.history), label: 'التاريخ'),
        ],
      ),
    );
  }

  Widget _buildTradingTab(
    double activePrice,
    double winRate,
    double totalFloatingPnl,
    PaperPosition? activePos,
  ) {
    return ListView(
      padding: const EdgeInsets.all(14),
      children: [
        _buildTopStatsCard(winRate, totalFloatingPnl),
        const SizedBox(height: 12),
        SizedBox(
          height: 46,
          child: ElevatedButton.icon(
            style: ElevatedButton.styleFrom(
              backgroundColor:
                  isRunning ? const Color(0xFF7F1D1D) : const Color(0xFF15803D),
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
      ],
    );
  }

  Widget _buildHistoryTab() {
    if (tradeHistory.isEmpty) {
      return const Center(
        child: Text(
          'لا توجد عمليات محفوظة في تاريخ الصفقات.',
          style: TextStyle(color: Colors.white60),
        ),
      );
    }

    return ListView.builder(
      padding: const EdgeInsets.all(14),
      itemCount: tradeHistory.length,
      itemBuilder: (_, i) {
        final rec = tradeHistory[i];
        final isProfit = rec.pnlUsdt >= 0;
        final color = isProfit ? const Color(0xFF22C55E) : const Color(0xFFEF4444);
        final sign = isProfit ? '+' : '';
        final sideText = rec.side == TradeSide.long ? 'LONG' : 'SHORT';
        final dt = rec.closedAt;
        final stamp =
            '${dt.year}/${dt.month.toString().padLeft(2, '0')}/${dt.day.toString().padLeft(2, '0')} '
            '${dt.hour.toString().padLeft(2, '0')}:${dt.minute.toString().padLeft(2, '0')}';

        return Container(
          margin: const EdgeInsets.only(bottom: 10),
          padding: const EdgeInsets.all(12),
          decoration: BoxDecoration(
            color: const Color(0xFF131926),
            borderRadius: BorderRadius.circular(12),
            border: Border.all(color: Colors.white12),
          ),
          child: Row(
            children: [
              Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text(
                    '$sideText • ${rec.closeType}',
                    style: const TextStyle(fontWeight: FontWeight.bold, fontSize: 13),
                  ),
                  const SizedBox(height: 3),
                  Text(
                    'دخول ${rec.entryPrice.toStringAsFixed(1)} → خروج ${rec.exitPrice.toStringAsFixed(1)}',
                    style: const TextStyle(color: Colors.white70, fontSize: 12),
                  ),
                  Text(stamp, style: const TextStyle(color: Colors.white38, fontSize: 11)),
                ],
              ),
              const Spacer(),
              Column(
                crossAxisAlignment: CrossAxisAlignment.end,
                children: [
                  Text(
                    '$sign${rec.pnlPct.toStringAsFixed(2)}%',
                    style: TextStyle(color: color, fontWeight: FontWeight.bold, fontSize: 15),
                  ),
                  Text(
                    '$sign${rec.pnlUsdt.toStringAsFixed(2)} USDT',
                    style: TextStyle(color: color, fontSize: 12),
                  ),
                ],
              ),
            ],
          ),
        );
      },
    );
  }

  Widget _buildTopStatsCard(double winRate, double floatingPnl) {
    final pnlColor =
        floatingPnl >= 0 ? const Color(0xFF22C55E) : const Color(0xFFEF4444);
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
    final sideColor =
        pos.side == TradeSide.long ? const Color(0xFF38BDF8) : const Color(0xFFF59E0B);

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
                    color: sideColor.withValues(alpha: 0.18),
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
                Text('SL: ${pos.sl.toStringAsFixed(1)}',
                    style: const TextStyle(color: Color(0xFFEF4444), fontSize: 12)),
                Text('TP: ${pos.tp.toStringAsFixed(1)}',
                    style: const TextStyle(color: Color(0xFF22C55E), fontSize: 12)),
                Text('حجم: ${pos.sizeBtc.toStringAsFixed(4)}',
                    style: const TextStyle(color: Colors.white60, fontSize: 12)),
              ],
            ),
            const SizedBox(height: 10),
            SizedBox(
              width: double.infinity,
              child: ElevatedButton(
                style: ElevatedButton.styleFrom(
                  backgroundColor: const Color(0xFF991B1B),
                  foregroundColor: Colors.white,
                  padding: const EdgeInsets.symmetric(vertical: 8),
                ),
                onPressed: () =>
                    _closePosition(pos, currentPrice, fraction: 1.0, reason: 'يدوي'),
                child: const Text('إنهاء الصفقة', style: TextStyle(fontWeight: FontWeight.bold)),
              ),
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
          ? const Center(
              child: Text('جاري جمع بيانات الشموع...', style: TextStyle(color: Colors.white54)),
            )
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
    for (
