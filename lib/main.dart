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
  final String closeType;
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
      closedAt:
          DateTime.tryParse(json['closedAt']?.toString() ?? '') ?? DateTime.now(),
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

  int currentTab = 0;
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
    final encoded =
        tradeHistory.take(300).map((e) => jsonEncode(e.toJson())).toList();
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
            style:
                ElevatedButton.styleFrom(backgroundColor: const Color(0xFF991B1B)),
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
        content:
            const Text('سيتم حذف جميع العمليات المسجلة في تاريخ الصفقات نهائياً.'),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx, false),
            child: const Text('إلغاء'),
          ),
          ElevatedButton(
            style:
                ElevatedButton.styleFrom(backgroundColor: const Color(0xFF991B1B)),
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
    final klineUri =
        Uri.parse('wss://stream.binance.com:9443/ws/btcusdt@kline_1m');

    _tradeChannel = WebSocketChannel.connect(tradeUri);
    _klineChannel = WebSocketChannel.connect(klineUri);

    setState(() => isRunning = true);

    _tradeSub = _tradeChannel!.stream.listen(
      (event) {
        try {
          final data = jsonDecode(event.toString()) as Map<String, dynamic>;
          final price = double.tryParse(data['p'].toString());
          if (price == null) return;
          _onPriceTick(price);
        } catch (_) {}
      },
      onError: (_) {},
    );

    _klineSub = _klineChannel!.stream.listen(
      (event) {
        try {
          final data = jsonDecode(event.toString()) as Map<String, dynamic>;
          final k = data['k'] as Map<String, dynamic>?;
          if (k == null) return;

          _upsertCandle(
            Candle(
              openTimeMs: (k['t'] as num).toInt(),
              open: double.tryParse(k['o'].toString()) ?? 0,
              high: double.tryParse(k['h'].toString()) ?? 0,
              low: double.tryParse(k['l'].toString()) ?? 0,
              close: double.tryParse(k['c'].toString()) ?? 0,
            ),
          );
        } catch (_) {}
      },
      onError: (_) {},
    );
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
      candles.add(
        Candle(
          openTimeMs: nowMinute,
          open: price,
          high: price,
          low: price,
          close: price,
        ),
      );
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
    final variance = slice
            .map((p) => pow(p - mean, 2))
            .reduce((a, b) => a + b) /
        slice.length;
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
      final hitSl =
          pos.side == TradeSide.long ? price <= pos.sl : price >= pos.sl;
      final hitTp =
          pos.side == TradeSide.long ? price >= pos.tp : price <= pos.tp;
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
