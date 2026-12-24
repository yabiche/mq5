//+------------------------------------------------------------------+
//|                                              ExportSimData.mq5   |
//|  Script : exporte les bougies M1 (et le spread) des symboles     |
//|  tradés, pour simulateur_signaux.py.                             |
//|                                                                  |
//|  Sortie (MQL5\Files\sim_data\) :                                 |
//|    <Symbole>_M1.csv   time;open;high;low;close;spread            |
//|    symbols_meta.csv   symbol;digits;point;tick_size;tick_value;  |
//|                       contract_size;volume_min;volume_step       |
//|  Heure = heure serveur MT5 (la même que archive_signaux_EA.txt). |
//|                                                                  |
//|  Avant de lancer : Outils > Options > Graphiques > "Barres max   |
//|  dans le graphique" = Illimité, sinon l'historique est tronqué.  |
//|  Le script ne passe aucun ordre.                                 |
//+------------------------------------------------------------------+
#property copyright "Parfait JABEA"
#property version   "1.00"
#property script_show_inputs

input string   InpSymbols   = "";            // Symboles séparés par des virgules (vide = Market Watch)
input datetime InpFrom      = D'2026.06.01'; // Début de l'export (heure serveur)
input datetime InpTo        = 0;             // Fin (0 = maintenant)
input string   InpOutFolder = "sim_data";    // Sous-dossier de MQL5\Files

string FileKey(const string symbol)
{
   // Même règle que simulateur_signaux.py : tout ce qui n'est pas lettre ou
   // chiffre devient "_", sans "_" répétés ni en bordure.
   string out = "";
   bool lastUnderscore = true;
   for(int i = 0; i < StringLen(symbol); i++)
   {
      ushort ch = StringGetCharacter(symbol, i);
      bool alnum = (ch >= '0' && ch <= '9') || (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z');
      if(alnum)
      {
         out += ShortToString(ch);
         lastUnderscore = false;
      }
      else if(!lastUnderscore)
      {
         out += "_";
         lastUnderscore = true;
      }
   }
   while(StringLen(out) > 0 && StringGetCharacter(out, StringLen(out) - 1) == '_')
      out = StringSubstr(out, 0, StringLen(out) - 1);
   return out;
}

bool ExportSymbol(const string symbol, const datetime from, const datetime to, const int metaHandle)
{
   if(!SymbolSelect(symbol, true))
   {
      PrintFormat("❌ Symbole introuvable : %s", symbol);
      return false;
   }

   MqlRates rates[];
   ArraySetAsSeries(rates, false);

   // Le terminal télécharge l'historique à la demande : quelques essais.
   int copied = -1;
   for(int attempt = 0; attempt < 10 && !IsStopped(); attempt++)
   {
      copied = CopyRates(symbol, PERIOD_M1, from, to, rates);
      if(copied > 0 && (attempt > 0 || (int)SeriesInfoInteger(symbol, PERIOD_M1, SERIES_SYNCHRONIZED) == 1))
         break;
      Sleep(1500);
   }
   if(copied <= 0)
   {
      PrintFormat("❌ %s : aucune bougie M1 (erreur %d)", symbol, GetLastError());
      return false;
   }

   string path = InpOutFolder + "\\" + FileKey(symbol) + "_M1.csv";
   int h = FileOpen(path, FILE_WRITE | FILE_CSV | FILE_ANSI, ';');
   if(h == INVALID_HANDLE)
   {
      PrintFormat("❌ Impossible d'écrire %s (erreur %d)", path, GetLastError());
      return false;
   }
   int digits = (int)SymbolInfoInteger(symbol, SYMBOL_DIGITS);
   FileWrite(h, "time", "open", "high", "low", "close", "spread");
   for(int i = 0; i < copied; i++)
   {
      FileWrite(h, TimeToString(rates[i].time, TIME_DATE | TIME_SECONDS),
                DoubleToString(rates[i].open, digits), DoubleToString(rates[i].high, digits),
                DoubleToString(rates[i].low, digits), DoubleToString(rates[i].close, digits),
                IntegerToString(rates[i].spread));
   }
   FileClose(h);

   FileWrite(metaHandle, symbol, IntegerToString(digits),
             DoubleToString(SymbolInfoDouble(symbol, SYMBOL_POINT), 10),
             DoubleToString(SymbolInfoDouble(symbol, SYMBOL_TRADE_TICK_SIZE), 10),
             DoubleToString(SymbolInfoDouble(symbol, SYMBOL_TRADE_TICK_VALUE), 10),
             DoubleToString(SymbolInfoDouble(symbol, SYMBOL_TRADE_CONTRACT_SIZE), 4),
             DoubleToString(SymbolInfoDouble(symbol, SYMBOL_VOLUME_MIN), 4),
             DoubleToString(SymbolInfoDouble(symbol, SYMBOL_VOLUME_STEP), 4));

   PrintFormat("✅ %s : %d bougies M1 (%s -> %s) -> %s", symbol, copied,
               TimeToString(rates[0].time), TimeToString(rates[copied - 1].time), path);
   return true;
}

void OnStart()
{
   datetime to = (InpTo == 0 ? TimeCurrent() : InpTo);
   if(InpFrom >= to)
   {
      Print("❌ InpFrom doit être antérieur à InpTo");
      return;
   }

   string symbols[];
   int n = 0;
   if(StringLen(InpSymbols) > 0)
   {
      string parts[];
      int k = StringSplit(InpSymbols, ',', parts);
      for(int i = 0; i < k; i++)
      {
         string s = parts[i];
         StringTrimLeft(s);
         StringTrimRight(s);
         if(StringLen(s) == 0) continue;
         ArrayResize(symbols, n + 1);
         symbols[n++] = s;
      }
   }
   else
   {
      int total = SymbolsTotal(true);
      ArrayResize(symbols, total);
      for(int i = 0; i < total; i++)
         symbols[n++] = SymbolName(i, true);
   }
   if(n == 0)
   {
      Print("❌ Aucun symbole à exporter");
      return;
   }

   int meta = FileOpen(InpOutFolder + "\\symbols_meta.csv", FILE_WRITE | FILE_CSV | FILE_ANSI, ';');
   if(meta == INVALID_HANDLE)
   {
      PrintFormat("❌ Impossible d'écrire symbols_meta.csv (erreur %d)", GetLastError());
      return;
   }
   FileWrite(meta, "symbol", "digits", "point", "tick_size", "tick_value", "contract_size", "volume_min", "volume_step");

   int ok = 0;
   for(int i = 0; i < n && !IsStopped(); i++)
      if(ExportSymbol(symbols[i], InpFrom, to, meta))
         ok++;
   FileClose(meta);

   PrintFormat("📦 Export terminé : %d/%d symbole(s) dans MQL5\\Files\\%s", ok, n, InpOutFolder);
}
