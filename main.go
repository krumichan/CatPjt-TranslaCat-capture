// Package main は既存の go run . と運用ビルドとの互換エントリー。
package main

import "github.com/KrumiChan/CatPjt-TranslaCat-capture/internal/config"

func main() { config.Run() }
