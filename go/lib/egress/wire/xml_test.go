package wire

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

var featureXML = compileFixture("feature_xml")

const ecbDaily = `<?xml version="1.0" encoding="UTF-8"?>
<gesmes:Envelope xmlns:gesmes="http://www.gesmes.org/xml/2002-08-01" xmlns="http://www.ecb.int/vocabulary/2002-08-01/eurofxref">
	<gesmes:subject>Reference rates</gesmes:subject>
	<gesmes:Sender><gesmes:name>European Central Bank</gesmes:name></gesmes:Sender>
	<Date>not the header</Date>
	<Cube>
		<Cube time='2026-12-23'>
			<Cube currency='USD' rate='1.0678'/>
			<Cube currency='CZK' rate='24.912'/>
		</Cube>
		<Cube time='2026-12-22'>
			<Cube currency='USD' rate='1.0701'/>
		</Cube>
	</Cube>
</gesmes:Envelope>`

func xmlCall() (callMethod protoreflect.MethodDescriptor) {
	return featureXML.Services().ByName("FeatureXmlApi").Methods().ByName("GetDaily")
}

func TestUnmarshalXML_ECBDaily(t *testing.T) {
	m := xmlCall()
	call := Call(m)
	if !IsXMLResponse(call) {
		t.Fatal("the fixture's call is not a plain-XML response")
	}
	out := dynamicpb.NewMessage(m.Output())
	if err := UnmarshalXML(call, []byte(ecbDaily), out); err != nil {
		t.Fatal(err)
	}
	f := func(m protoreflect.Message, name string) protoreflect.Value {
		return m.Get(m.Descriptor().Fields().ByName(protoreflect.Name(name)))
	}
	if got := f(out, "subject").String(); got != "Reference rates" {
		t.Errorf("subject = %q", got)
	}
	if got := f(out, "date").String(); got != "" {
		t.Errorf("date (a header field) = %q, want it untouched by the body", got)
	}
	days := f(f(out, "cube").Message(), "days").List()
	if days.Len() != 2 {
		t.Fatalf("days = %d, want 2", days.Len())
	}
	day := days.Get(0).Message()
	rates := f(day, "cube").List()
	if f(day, "time").String() != "2026-12-23" || rates.Len() != 2 {
		t.Fatalf("first day = %s with %d rates", f(day, "time").String(), rates.Len())
	}
	czk := rates.Get(1).Message()
	if f(czk, "currency").String() != "CZK" || f(czk, "rate").Float() != 24.912 {
		t.Errorf("second rate = %s %v", f(czk, "currency").String(), f(czk, "rate").Float())
	}
}

func TestUnmarshalXML_Refusals(t *testing.T) {
	m := xmlCall()
	for doc, want := range map[string]string{
		`<?xml version="1.0"?><!-- nothing -->`: "no root element",
		`<Other/>`:                              `the root element is "Other"`,
		`<Envelope><Cube><Cube time="x"><Cube rate="abc"/></Cube></Cube></Envelope>`: "rate",
		`<Envelope><Cube>`: "xml:",
	} {
		err := UnmarshalXML(Call(m), []byte(doc), dynamicpb.NewMessage(m.Output()))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want it to mention %q", doc, err, want)
		}
	}
}
