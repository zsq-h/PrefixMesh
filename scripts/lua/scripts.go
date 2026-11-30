package lua

import _ "embed"

//go:embed reserve.lua
var Reserve string

//go:embed settle.lua
var Settle string
