package main

import "strconv"

func parseInt(s string) (int64, error) { return strconv.ParseInt(s, 10, 64) }
func uitoa(v uint64) string            { return strconv.FormatUint(v, 10) }
