package service

import (
	"fmt"
	"time"

	_ "time/tzdata" // the container may not have time zones
)

const newYork = "America/New_York"

// settle is how long after the closing bell a candle is taken as final.
const settle = 15 * time.Minute

// calendar knows when the daily candles of a symbol close.
type calendar struct {
	loc *time.Location
	// closes is when the day's candle is final, counted from its midnight.
	closes   time.Duration
	weekdays bool // no candles at weekends
}

// calendarFor takes the exchange's time zone, which is empty for crypto and forex: they have a candle for every day in UTC.
func calendarFor(timezone string) (calendar, error) {
	if timezone == "" {
		return calendar{loc: time.UTC, closes: 24 * time.Hour}, nil
	}
	loc, err := time.LoadLocation(timezone)
	if err != nil {
		return calendar{}, fmt.Errorf("exchange time zone: %w", err)
	}
	if timezone == newYork {
		return calendar{loc: loc, closes: 16*time.Hour + settle, weekdays: true}, nil
	}
	// Closing times elsewhere are not known here, and some exchanges trade on Sundays. The end of the day is always safe.
	return calendar{loc: loc, closes: 24 * time.Hour}, nil
}

// closing returns when the candle of a date is final.
func (c calendar) closing(date time.Time) time.Time {
	y, m, d := date.Date()
	hours, minutes := int(c.closes/time.Hour), int(c.closes%time.Hour/time.Minute)
	return time.Date(y, m, d, hours, minutes, 0, 0, c.loc) // by the wall clock, so right on daylight saving days too
}

// closed reports whether the candle with this date is final.
func (c calendar) closed(date string, now time.Time) bool {
	d, err := time.Parse(time.DateOnly, date)
	return err == nil && !c.closing(d).After(now)
}

func (c calendar) trades(day time.Time) bool {
	return !c.weekdays || day.Weekday() != time.Saturday && day.Weekday() != time.Sunday
}

// next returns when the next candle closes.
func (c calendar) next(now time.Time) time.Time {
	for day := now.In(c.loc); ; day = day.AddDate(0, 0, 1) {
		if at := c.closing(day); c.trades(day) && at.After(now) {
			return at
		}
	}
}

// latest returns the date of the last candle that should exist. A holiday makes it wrong, which costs only extra requests.
func (c calendar) latest(now time.Time) string {
	for day := now.In(c.loc); ; day = day.AddDate(0, 0, -1) {
		if c.trades(day) && !c.closing(day).After(now) {
			return day.Format(time.DateOnly)
		}
	}
}
