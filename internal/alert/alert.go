// Package alert is where alerts go. Workers call Send; every channel delivers it.
//
// Only the console channel is built, because the brief asks for a printed line.
// Slack, email or a status website would be more functions with the same
// signature, added to Channels.
package alert

import "github.com/ADJet1437/paligo-uptime/internal/uptime"

// Channel delivers one alert.
type Channel func(url string, failures int, reason string)

// Channels receive every alert, in order.
var Channels = []Channel{Console} // + slack, email, website

// Console prints the alert line the brief asks for.
func Console(url string, failures int, reason string) {
	uptime.Log("alert", "ALERT %s failed %d times in a row (%s)", url, failures, reason)
}

// Send hands an alert to every channel.
func Send(url string, failures int, reason string) {
	for _, channel := range Channels {
		channel(url, failures, reason)
	}
}
