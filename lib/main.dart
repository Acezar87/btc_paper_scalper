import 'dart:convert';
import 'dart:math';
import 'package:flutter/material.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

void main() => runApp(const BtcScalperApp());

class BtcScalperApp extends StatelessWidget {
  const BtcScalperApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      debugShowCheckedModeBanner: false,
      title: 'BTC Paper Scalper',
      theme: ThemeData.dark(),
      home: const ScalperScreen(),
    );
  }
}

class ScalperScreen extends StatefulWidget {
  const ScalperScreen({super.key});

  @override
  State<ScalperScreen> createState() => _ScalperScreenState();
}

class _ScalperScreenState extends State<ScalperScreen> {
  WebSocketChannel? _channel;
  bool _running = false;

  double balance = 1000.0; // رصيد وهمي ابتدائي
  final double riskPct = 0.01; // 1% مخاطرة لكل صفقة
  final double slPct = 0.005; // وقف خسارة 0.5%
  final double tpPct = 0.01; // هدف 1.0% (نسبة 1:2)
  final double feePct = 0.001; // عمولة تقديرية 0.1%

  double? lastPrice;
  double? ema9;
  double? ema21;
  double? prevEma9;
  double? prevEma21;

  String? openSide;
  double? entryPrice;
  double? positionSizeBtc;
  double? stopLoss;
  double? takeProfit;

  int tradesCount = 0;
  int winsCount = 0;
  final List<String> logs = [];

  void _toggleBot() {
    if (_running) {
      _channel?.sink.close();
      setState(() => _running = false);
      return;
    }

    final uri = Uri.parse('wss://stream.binance.com:9443/ws/btcusdt@trade');
    _channel = WebSocketChannel.connect(uri);
    setState(() => _running = true);

    _channel!.stream.listen((raw) {
      final data = jsonDecode(raw);
      final price = double.tryParse(data['p'] ?? '');
      if (price == null) return;
      _onPriceTick(price);
    }, onError: (_) {
      setState(() => _running = false);
    });
  }

  double _updateEma(double? prevEma, double price, int period) {
    if (prevEma == null) return price;
    final k = 2.0 / (period + 1.0);
    return price * k + prevEma * (1.0 - k);
  }

  void _onPriceTick(double price) {
    prevEma9 = ema9;
    prevEma21 = ema21;
    ema9 = _updateEma(ema9, price, 9);
    ema21 = _updateEma(ema21, price, 21);

    if (openSide == 'LONG' && entryPrice != null && positionSizeBtc != null) {
      if (price <= stopLoss! || price >= takeProfit!) {
        final exitFee = price * positionSizeBtc! * feePct;
        final pnl = (price - entryPrice!) * positionSizeBtc! - exitFee;
        balance += pnl;
        tradesCount++;
        if (pnl > 0) winsCount++;
        logs.insert(
          0,
          'إغلاق LONG @ ${price.toStringAsFixed(2)} | PnL: ${pnl.toStringAsFixed(2)} USDT',
        );
        openSide = null;
        entryPrice = null;
        positionSizeBtc = null;
        stopLoss = null;
        takeProfit = null;
      }
    } else if (_running &&
        openSide == null &&
        prevEma9 != null &&
        prevEma21 != null &&
        ema9 != null &&
        ema21 != null) {
      final crossedUp = prevEma9! <= prevEma21! && ema9! > ema21!;
      if (crossedUp) {
        final riskAmount = balance * riskPct;
        final slDistance = max(price * slPct, 1.0);
        positionSizeBtc = riskAmount / slDistance;
        final entryFee = price * positionSizeBtc! * feePct;
        balance -= entryFee;

        openSide = 'LONG';
        entryPrice = price;
        stopLoss = price * (1 - slPct);
        takeProfit = price * (1 + tpPct);
        logs.insert(
          0,
          'دخول LONG @ ${price.toStringAsFixed(2)} | SL: ${stopLoss!.toStringAsFixed(2)}',
        );
      }
    }

    setState(() => lastPrice = price);
  }

  @override
  void dispose() {
    _channel?.sink.close();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final winRate = tradesCount == 0 ? 0.0 : (winsCount / tradesCount) * 100;
    return Scaffold(
      appBar: AppBar(title: const Text('BTC/USDT Paper Scalper')),
      body: Padding(
        padding: const EdgeInsets.all(16),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            Text(
              'السعر اللحظي: ${lastPrice?.toStringAsFixed(2) ?? "..."} USDT',
              style: const TextStyle(fontSize: 20, fontWeight: FontWeight.bold),
            ),
            const SizedBox(height: 8),
            Text('الرصيد الوهمي: ${balance.toStringAsFixed(2)} USDT'),
            Text('الصفقات: $tradesCount | نسبة النجاح: ${winRate.toStringAsFixed(1)}%'),
            Text('الحالة: ${openSide ?? "لا توجد صفقة مفتوحة"}'),
            const SizedBox(height: 12),
            ElevatedButton(
              onPressed: _toggleBot,
              child: Text(_running ? 'إيقاف البوت' : 'تشغيل البوت التجريبي'),
            ),
            const SizedBox(height: 12),
            const Text('سجل التنفيذ الوهمي:'),
            Expanded(
              child: ListView.builder(
                itemCount: logs.length,
                itemBuilder: (_, i) => Text(logs[i]),
              ),
            ),
          ],
        ),
      ),
    );
  }
}
