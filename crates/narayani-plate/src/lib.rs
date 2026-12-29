/*
The number Province-4-15-23-KHA-5555 appears to follow Nepal's provincial vehicle registration numbering system.

Here is a breakdown of its components:

Component

Meaning

Province-4

Province No. 4, now known as Gandaki Province

15

Transport Management Office or registration office code

23

Vehicle group/lot or registration series indicator

KHA (ख)

Vehicle category code

5555

Individual vehicle registration number

Meaning of KHA (ख)
In Nepal's traditional vehicle registration classification:

क (KA) – Private heavy vehicle

ख (KHA) – Public/commercial heavy vehicle

ग (GA) – Government heavy vehicle

Therefore, KHA generally indicates a public or commercial heavy vehicle, such as a bus or truck.

Amarnepal
+1

Overall interpretation
Province-4-15-23-KHA-5555 can be interpreted as a vehicle registered in Gandaki Province, under transport office code 15, in group 23, with registration number 5555.

Important: The exact meanings of 15 and 23 should be verified against the relevant Transport Management Office's registration records. Also, this is not the same as the newer embossed number plate format
 
 */

use std::fmt;
use std::str::FromStr;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VehicleParseError {
    EmptyInput,
    InvalidFormat(String),
    InvalidStateOrZone(String),
    InvalidTransportOffice(String),
    InvalidGroupCode(String),
    InvalidCategory(String),
    InvalidRegistrationNumber(String),
}

impl fmt::Display for VehicleParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyInput => write!(f, "Vehicle number string cannot be empty"),
            Self::InvalidFormat(s) => write!(f, "Invalid vehicle number format: '{s}'"),
            Self::InvalidStateOrZone(s) => write!(f, "Unrecognized province, state, or zone: '{s}'"),
            Self::InvalidTransportOffice(s) => write!(f, "Invalid transport office code: '{s}'"),
            Self::InvalidGroupCode(s) => write!(f, "Invalid group/lot code: '{s}'"),
            Self::InvalidCategory(s) => write!(f, "Invalid vehicle category code: '{s}'"),
            Self::InvalidRegistrationNumber(s) => write!(f, "Invalid registration number: '{s}'"),
        }
    }
}

impl std::error::Error for VehicleParseError {}

// Supports all 7 Provinces of Nepal (P1..P7) and all 14 Zones of Nepal
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VehicleState {
    // 7 Provinces (State / Provincial format)
    P1, // Koshi Province (Province 1)
    P2, // Madhesh Province (Province 2)
    P3, // Bagmati Province (Province 3)
    P4, // Gandaki Province (Province 4)
    P5, // Lumbini Province (Province 5)
    P6, // Karnali Province (Province 6)
    P7, // Sudurpashchim Province (Province 7)

    // 14 Zones (Zonal format)
    Mechi,       // ME
    Koshi,       // KO
    Sagarmatha,  // SA
    Janakpur,    // JA
    Bagmati,     // BA
    Narayani,    // NA
    Gandaki,     // GA
    Lumbini,     // LU
    Dhaulagiri,  // DHA / DHAU
    Rapti,       // RA
    Karnali,     // KA
    Bheri,       // BHE
    Seti,        // SE
    Mahakali,    // MA
}

impl VehicleState {
    pub fn is_provincial(&self) -> bool {
        matches!(
            self,
            Self::P1 | Self::P2 | Self::P3 | Self::P4 | Self::P5 | Self::P6 | Self::P7
        )
    }

    pub fn is_zonal(&self) -> bool {
        !self.is_provincial()
    }

    /// Zero-allocation stack-buffer parser for provincial states.
    fn parse_provincial_opt(s: &str) -> Option<Self> {
        Self::parse_provincial_tokens_opt(&[s])
    }

    fn parse_provincial_tokens_opt(tokens: &[&str]) -> Option<Self> {
        let mut buf = [0u8; 64];
        let mut len = 0usize;
        let push_ascii = |buf: &mut [u8; 64], len: &mut usize, s: &str| -> bool {
            for b in s.bytes() {
                if *len >= buf.len() {
                    return false;
                }
                buf[*len] = b.to_ascii_uppercase();
                *len += 1;
            }
            true
        };
        for part in tokens {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                continue;
            }
            if trimmed.is_ascii() {
                for &b in trimmed.as_bytes() {
                    if b.is_ascii_alphanumeric() {
                        if len >= buf.len() {
                            return None;
                        }
                        buf[len] = b.to_ascii_uppercase();
                        len += 1;
                    } else if b == b'-' || b == b'.' || b.is_ascii_whitespace() {
                        continue;
                    } else {
                        return None;
                    }
                }
            } else {
                // Normalize Devanagari province tokens word-by-word (splitting on '.', '।', '-', whitespace).
                for sub in trimmed.split(|c: char| c == '-' || c == '.' || c == '।' || c.is_whitespace()) {
                    if sub.is_empty() {
                        continue;
                    }
                    let mapped = match sub {
                        "को" | "कोशी" => Some("KO"),
                        "म" => Some("MA"),
                        "मधेश" | "मदेश" => Some("MADHESH"),
                        "बा" | "बाग" | "बागमती" => Some("BAGMATI"),
                        "ग" | "गण्डकी" | "गन्डकी" => Some("GANDAKI"),
                        "लु" | "लुम्बिनी" | "लुम्विनी" => Some("LUMBINI"),
                        "क" | "कर्णाली" => Some("KARNALI"),
                        "सु" => Some("SU"),
                        "प" => Some("PA"),
                        "सुप" => Some("SUPA"),
                        "सुदूरपश्चिम" | "सुदुरपश्चिम" => Some("SUDURPASHCHIM"),
                        "प्र" | "प्रदेश" => Some("PRA"),
                        "स्टेट" | "राज्य" => Some("STATE"),
                        "पी" | "पि" => Some("P"),
                        "नं" | "न" => Some("NO"),
                        _ => {
                            let mut ok = true;
                            for c in sub.chars() {
                                if let Some(d) = devanagari_digit_to_ascii(c) {
                                    if !push_ascii(&mut buf, &mut len, std::str::from_utf8(&[d]).unwrap_or("")) {
                                        return None;
                                    }
                                } else if c.is_ascii_alphanumeric() {
                                    if len >= buf.len() {
                                        return None;
                                    }
                                    buf[len] = (c as u8).to_ascii_uppercase();
                                    len += 1;
                                } else {
                                    ok = false;
                                    break;
                                }
                            }
                            if ok {
                                continue;
                            }
                            None
                        }
                    };
                    if let Some(m) = mapped {
                        if !push_ascii(&mut buf, &mut len, m) {
                            return None;
                        }
                    } else {
                        return None;
                    }
                }
            }
        }
        if len == 0 {
            return None;
        }
        let normalized = std::str::from_utf8(&buf[..len]).ok()?;
        match normalized {
            "P1" | "P01" | "PR1" | "PR01" | "PRO1" | "PRO01" | "PRA1" | "PRA01"
            | "PROVINCE1" | "PRADESH1" | "STATE1" | "NO1" | "NO01" | "PRADESHNO1" | "PROVINCENO1"
            | "PROVINCE01" | "PRADESH01" | "STATE01" | "PRANO1" | "PRANO01"
            | "KOP" | "KOPRA" | "KOSHIPRA" | "KOSHIPRADESH" | "KOSHIPROVINCE" | "KOSHISTATE" | "KOSHI" => {
                Some(Self::P1)
            }
            "P2" | "P02" | "PR2" | "PR02" | "PRO2" | "PRO02" | "PRA2" | "PRA02"
            | "PROVINCE2" | "PRADESH2" | "STATE2" | "NO2" | "NO02" | "PRADESHNO2" | "PROVINCENO2"
            | "PROVINCE02" | "PRADESH02" | "STATE02" | "PRANO2" | "PRANO02"
            | "MAP" | "MAPRA" | "MADHESHPRA" | "MADHESHPRADESH" | "MADHESHPROVINCE" | "MADHESHSTATE"
            | "MADHESH" | "MADESHPRA" | "MADESHPRADESH" | "MADESHPROVINCE" | "MADESH" => {
                Some(Self::P2)
            }
            "P3" | "P03" | "PR3" | "PR03" | "PRO3" | "PRO03" | "PRA3" | "PRA03"
            | "PROVINCE3" | "PRADESH3" | "STATE3" | "NO3" | "NO03" | "PRADESHNO3" | "PROVINCENO3"
            | "PROVINCE03" | "PRADESH03" | "STATE03" | "PRANO3" | "PRANO03"
            | "BAP" | "BAPRA" | "BAGMATIPRA" | "BAGMATIPRADESH" | "BAGMATIPROVINCE" | "BAGMATISTATE"
            | "BAGMATI" => Some(Self::P3),
            "P4" | "P04" | "PR4" | "PR04" | "PRO4" | "PRO04" | "PRA4" | "PRA04"
            | "PROVINCE4" | "PRADESH4" | "STATE4" | "NO4" | "NO04" | "PRADESHNO4" | "PROVINCENO4"
            | "PROVINCE04" | "PRADESH04" | "STATE04" | "PRANO4" | "PRANO04"
            | "GAP" | "GAPRA" | "GANDAKIPRA" | "GANDAKIPRADESH" | "GANDAKIPROVINCE" | "GANDAKISTATE"
            | "GANDAKI" => Some(Self::P4),
            "P5" | "P05" | "PR5" | "PR05" | "PRO5" | "PRO05" | "PRA5" | "PRA05"
            | "PROVINCE5" | "PRADESH5" | "STATE5" | "NO5" | "NO05" | "PRADESHNO5" | "PROVINCENO5"
            | "PROVINCE05" | "PRADESH05" | "STATE05" | "PRANO5" | "PRANO05"
            | "LUP" | "LUPRA" | "LUMBINIPRA" | "LUMBINIPRADESH" | "LUMBINIPROVINCE" | "LUMBINISTATE"
            | "LUMBINI" => Some(Self::P5),
            "P6" | "P06" | "PR6" | "PR06" | "PRO6" | "PRO06" | "PRA6" | "PRA06"
            | "PROVINCE6" | "PRADESH6" | "STATE6" | "NO6" | "NO06" | "PRADESHNO6" | "PROVINCENO6"
            | "PROVINCE06" | "PRADESH06" | "STATE06" | "PRANO6" | "PRANO06"
            | "KAP" | "KAPRA" | "KARNALIPRA" | "KARNALIPRADESH" | "KARNALIPROVINCE" | "KARNALISTATE"
            | "KARNALI" => Some(Self::P6),
            "P7" | "P07" | "PR7" | "PR07" | "PRO7" | "PRO07" | "PRA7" | "PRA07"
            | "PROVINCE7" | "PRADESH7" | "STATE7" | "NO7" | "NO07" | "PRADESHNO7" | "PROVINCENO7"
            | "PROVINCE07" | "PRADESH07" | "STATE07" | "PRANO7" | "PRANO07"
            | "SUP" | "SUPP" | "SUPAP" | "SUPAPRA" | "SUPRA" | "SUDURPASHCHIMPRA"
            | "SUDURPASHCHIMPRADESH" | "SUDURPASHCHIMPROVINCE" | "SUDURPASHCHIMSTATE"
            | "SUDURPASHCHIM" | "SUDURPASCHIMPRA" | "SUDURPASCHIMPRADESH"
            | "SUDURPASCHIMPROVINCE" | "SUDURPASCHIM" => Some(Self::P7),
            _ => None,
        }
    }

    fn parse_zonal_opt(s: &str) -> Option<Self> {
        match s.trim().trim_matches('.') {
            "मे" | "मेची" => return Some(Self::Mechi),
            "को" | "कोशी" => return Some(Self::Koshi),
            "स" | "सगरमाथा" => return Some(Self::Sagarmatha),
            "ज" | "जनकपुर" => return Some(Self::Janakpur),
            "बा" | "बागमती" => return Some(Self::Bagmati),
            "ना" | "नारायणी" => return Some(Self::Narayani),
            "ग" | "गण्डकी" | "गन्डकी" => return Some(Self::Gandaki),
            "लु" | "लुम्बिनी" | "लुम्विनी" => return Some(Self::Lumbini),
            "ध" | "धवलागिरि" | "धौलागिरि" => return Some(Self::Dhaulagiri),
            "रा" | "राप्ती" => return Some(Self::Rapti),
            "क" | "कर्णाली" => return Some(Self::Karnali),
            "भे" | "भेरी" => return Some(Self::Bheri),
            "से" | "सेती" => return Some(Self::Seti),
            "म" | "महाकाली" => return Some(Self::Mahakali),
            _ => {}
        }
        let mut buf = [0u8; 32];
        let normalized = normalize_token_stack(s, &mut buf)?;
        match normalized {
            "ME" | "MECHI" => Some(Self::Mechi),
            "KO" | "KOSHI" => Some(Self::Koshi),
            "SA" | "SAGARMATHA" => Some(Self::Sagarmatha),
            "JA" | "JANAKPUR" => Some(Self::Janakpur),
            "BA" | "BAGMATI" => Some(Self::Bagmati),
            "NA" | "NARAYANI" => Some(Self::Narayani),
            "GA" | "GANDAKI" => Some(Self::Gandaki),
            "LU" | "LUMBINI" => Some(Self::Lumbini),
            "DHA" | "DHAU" | "DHAULAGIRI" => Some(Self::Dhaulagiri),
            "RA" | "RAPTI" => Some(Self::Rapti),
            "KA" | "KARNALI" => Some(Self::Karnali),
            "BHE" | "BHERI" => Some(Self::Bheri),
            "SE" | "SETI" => Some(Self::Seti),
            "MA" | "MAHAKALI" => Some(Self::Mahakali),
            _ => None,
        }
    }

    #[inline]
    fn canonical_upper_key_str(&self) -> &'static str {
        match self {
            Self::P1 => "PROVINCE1",
            Self::P2 => "PROVINCE2",
            Self::P3 => "PROVINCE3",
            Self::P4 => "PROVINCE4",
            Self::P5 => "PROVINCE5",
            Self::P6 => "PROVINCE6",
            Self::P7 => "PROVINCE7",
            Self::Mechi => "ME",
            Self::Koshi => "KO",
            Self::Sagarmatha => "SA",
            Self::Janakpur => "JA",
            Self::Bagmati => "BA",
            Self::Narayani => "NA",
            Self::Gandaki => "GA",
            Self::Lumbini => "LU",
            Self::Dhaulagiri => "DHA",
            Self::Rapti => "RA",
            Self::Karnali => "KA",
            Self::Bheri => "BHE",
            Self::Seti => "SE",
            Self::Mahakali => "MA",
        }
    }

    /// Parses a province/state identifier (used when the plate has 5 components or explicit province markers).
    pub fn parse_provincial(s: &str) -> Result<Self, VehicleParseError> {
        Self::parse_provincial_opt(s)
            .ok_or_else(|| VehicleParseError::InvalidStateOrZone(s.to_string()))
    }

    /// Parses a zonal identifier (used when the plate has 4 components).
    pub fn parse_zonal(s: &str) -> Result<Self, VehicleParseError> {
        Self::parse_zonal_opt(s)
            .ok_or_else(|| VehicleParseError::InvalidStateOrZone(s.to_string()))
    }
}

impl FromStr for VehicleState {
    type Err = VehicleParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut buf = [0u8; 32];
        let normalized = normalize_token_stack(s, &mut buf)
            .ok_or_else(|| VehicleParseError::InvalidStateOrZone(s.to_string()))?;
        match normalized {
            "ME" | "MECHI" => Ok(Self::Mechi),
            "KO" => Ok(Self::Koshi),
            "SA" | "SAGARMATHA" => Ok(Self::Sagarmatha),
            "JA" | "JANAKPUR" => Ok(Self::Janakpur),
            "BA" => Ok(Self::Bagmati),
            "NA" | "NARAYANI" => Ok(Self::Narayani),
            "GA" => Ok(Self::Gandaki),
            "LU" => Ok(Self::Lumbini),
            "DHA" | "DHAU" | "DHAULAGIRI" => Ok(Self::Dhaulagiri),
            "RA" | "RAPTI" => Ok(Self::Rapti),
            "KA" => Ok(Self::Karnali),
            "BHE" | "BHERI" => Ok(Self::Bheri),
            "SE" | "SETI" => Ok(Self::Seti),
            "MA" | "MAHAKALI" => Ok(Self::Mahakali),
            _ => Self::parse_provincial_opt(s)
                .or_else(|| Self::parse_zonal_opt(s))
                .ok_or_else(|| VehicleParseError::InvalidStateOrZone(s.to_string())),
        }
    }
}

impl fmt::Display for VehicleState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let canonical = match self {
            Self::P1 => "Province-1",
            Self::P2 => "Province-2",
            Self::P3 => "Province-3",
            Self::P4 => "Province-4",
            Self::P5 => "Province-5",
            Self::P6 => "Province-6",
            Self::P7 => "Province-7",
            Self::Mechi => "ME",
            Self::Koshi => "KO",
            Self::Sagarmatha => "SA",
            Self::Janakpur => "JA",
            Self::Bagmati => "BA",
            Self::Narayani => "NA",
            Self::Gandaki => "GA",
            Self::Lumbini => "LU",
            Self::Dhaulagiri => "DHA",
            Self::Rapti => "RA",
            Self::Karnali => "KA",
            Self::Bheri => "BHE",
            Self::Seti => "SE",
            Self::Mahakali => "MA",
        };
        write!(f, "{canonical}")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TransportOffice(pub u16);

impl FromStr for TransportOffice {
    type Err = VehicleParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        let code = trimmed
            .parse::<u16>()
            .map_err(|_| VehicleParseError::InvalidTransportOffice(s.to_string()))?;
        if code == 0 || code > 999 {
            return Err(VehicleParseError::InvalidTransportOffice(s.to_string()));
        }
        Ok(TransportOffice(code))
    }
}

impl fmt::Display for TransportOffice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GroupCode(pub u16);

impl FromStr for GroupCode {
    type Err = VehicleParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        let code = trimmed
            .parse::<u16>()
            .map_err(|_| VehicleParseError::InvalidGroupCode(s.to_string()))?;
        if code == 0 || code > 999 {
            return Err(VehicleParseError::InvalidGroupCode(s.to_string()));
        }
        Ok(GroupCode(code))
    }
}

impl fmt::Display for GroupCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Standard Nepal vehicle registration category codes
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VehicleCategory {
    KA,   // क - Private heavy vehicle
    KHA,  // ख - Public/commercial heavy vehicle
    GA,   // ग - Government heavy vehicle
    GHA,  // घ - Tourist/diplomatic/other heavy vehicle
    NGA,  // ङ - Power tiller / tractor / special
    CHA,  // च - Private light/medium vehicle (car, jeep, van)
    CHHA, // छ - Rented/commercial light vehicle
    JA,   // ज - Public/commercial light/medium vehicle (taxi, tempo, microbus)
    JHA,  // झ - Government light/medium vehicle
    NYA,  // ञ - Corporation/public enterprise light vehicle
    PA,   // प - Private two-wheeler (motorcycle, scooter)
    PHA,  // फ - Commercial/public two-wheeler
    BA,   // ब - Government two-wheeler
    BHA,  // भ - Customs/special vehicle
    MA,   // म - Special purpose vehicle
    YA,   // य - Tourist vehicle (green plate)
    RA,   // र - State/corporation vehicle
    LA,   // ल - Special/other
    WA,   // व - Special/other
    SHA,  // श - Special/other
    HA,   // ह - E-rickshaw / three-wheeler
    CD,   // Diplomatic vehicle
    UN,   // United Nations vehicle
}

impl VehicleCategory {
    #[inline]
    fn from_str_opt(s: &str) -> Option<Self> {
        let trimmed = s.trim();
        match trimmed {
            "क" => return Some(Self::KA),
            "ख" => return Some(Self::KHA),
            "ग" => return Some(Self::GA),
            "घ" => return Some(Self::GHA),
            "ङ" => return Some(Self::NGA),
            "च" => return Some(Self::CHA),
            "छ" => return Some(Self::CHHA),
            "ज" => return Some(Self::JA),
            "झ" => return Some(Self::JHA),
            "ञ" => return Some(Self::NYA),
            "प" => return Some(Self::PA),
            "फ" => return Some(Self::PHA),
            "ब" => return Some(Self::BA),
            "भ" => return Some(Self::BHA),
            "म" => return Some(Self::MA),
            "य" => return Some(Self::YA),
            "र" => return Some(Self::RA),
            "ल" => return Some(Self::LA),
            "व" => return Some(Self::WA),
            "श" => return Some(Self::SHA),
            "ह" => return Some(Self::HA),
            _ => {}
        }
        let bytes = trimmed.as_bytes();
        if bytes.len() < 2 || bytes.len() > 4 {
            return None;
        }
        let mut upper = [0u8; 4];
        for (i, &b) in bytes.iter().enumerate() {
            if !b.is_ascii_alphabetic() {
                return None;
            }
            upper[i] = b.to_ascii_uppercase();
        }
        match &upper[..bytes.len()] {
            b"KA" => Some(Self::KA),
            b"KHA" => Some(Self::KHA),
            b"GA" => Some(Self::GA),
            b"GHA" => Some(Self::GHA),
            b"NGA" | b"NA" => Some(Self::NGA),
            b"CHA" => Some(Self::CHA),
            b"CHHA" => Some(Self::CHHA),
            b"JA" => Some(Self::JA),
            b"JHA" => Some(Self::JHA),
            b"NYA" => Some(Self::NYA),
            b"PA" => Some(Self::PA),
            b"PHA" | b"FA" => Some(Self::PHA),
            b"BA" => Some(Self::BA),
            b"BHA" => Some(Self::BHA),
            b"MA" => Some(Self::MA),
            b"YA" => Some(Self::YA),
            b"RA" => Some(Self::RA),
            b"LA" => Some(Self::LA),
            b"WA" | b"VA" => Some(Self::WA),
            b"SHA" | b"SA" => Some(Self::SHA),
            b"HA" => Some(Self::HA),
            b"CD" => Some(Self::CD),
            b"UN" => Some(Self::UN),
            _ => None,
        }
    }

    #[inline]
    fn as_upper_str(&self) -> &'static str {
        match self {
            Self::KA => "KA",
            Self::KHA => "KHA",
            Self::GA => "GA",
            Self::GHA => "GHA",
            Self::NGA => "NGA",
            Self::CHA => "CHA",
            Self::CHHA => "CHHA",
            Self::JA => "JA",
            Self::JHA => "JHA",
            Self::NYA => "NYA",
            Self::PA => "PA",
            Self::PHA => "PHA",
            Self::BA => "BA",
            Self::BHA => "BHA",
            Self::MA => "MA",
            Self::YA => "YA",
            Self::RA => "RA",
            Self::LA => "LA",
            Self::WA => "WA",
            Self::SHA => "SHA",
            Self::HA => "HA",
            Self::CD => "CD",
            Self::UN => "UN",
        }
    }
}

impl FromStr for VehicleCategory {
    type Err = VehicleParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_str_opt(s).ok_or_else(|| VehicleParseError::InvalidCategory(s.to_string()))
    }
}

impl fmt::Display for VehicleCategory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_upper_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VehicleNumber {
    pub vehicle_state: VehicleState,
    pub transport_office: Option<TransportOffice>,
    pub group_code: GroupCode,
    pub vehicle_category: VehicleCategory,
    pub registration_number: u32,
}

impl VehicleNumber {
    pub fn new(
        vehicle_state: VehicleState,
        transport_office: Option<TransportOffice>,
        group_code: GroupCode,
        vehicle_category: VehicleCategory,
        registration_number: u32,
    ) -> Self {
        VehicleNumber {
            vehicle_state,
            transport_office,
            group_code,
            vehicle_category,
            registration_number,
        }
    }
}

fn normalize_token_stack<'a>(s: &str, buf: &'a mut [u8; 32]) -> Option<&'a str> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut len = 0usize;
    for c in trimmed.chars() {
        if c.is_ascii_alphanumeric() {
            if len >= buf.len() {
                return None;
            }
            buf[len] = (c as u8).to_ascii_uppercase();
            len += 1;
        } else if c == '-' || c.is_whitespace() {
            continue;
        } else {
            return None;
        }
    }
    if len == 0 {
        None
    } else {
        std::str::from_utf8(&buf[..len]).ok()
    }
}

/// Zero-allocation stack tokenization matching `tokenize_plate` rules exactly.
fn tokenize_plate_stack(s: &str) -> Option<([&str; 12], usize)> {
    let trimmed = s.trim();
    if trimmed.is_empty()
        || trimmed.starts_with('-')
        || trimmed.ends_with('-')
        || trimmed.contains("--")
    {
        return None;
    }
    let mut tokens = [""; 12];
    let mut count = 0usize;
    for segment in trimmed.split('-') {
        let segment = segment.trim();
        if segment.is_empty() {
            return None;
        }
        for word in segment.split_whitespace() {
            if count >= tokens.len() {
                return None;
            }
            tokens[count] = word;
            count += 1;
        }
    }
    Some((tokens, count))
}

#[inline]
fn devanagari_digit_to_ascii(c: char) -> Option<u8> {
    match c {
        '०' => Some(b'0'),
        '१' => Some(b'1'),
        '२' => Some(b'2'),
        '३' => Some(b'3'),
        '४' => Some(b'4'),
        '५' => Some(b'5'),
        '६' => Some(b'6'),
        '७' => Some(b'7'),
        '८' => Some(b'8'),
        '९' => Some(b'9'),
        _ => None,
    }
}

#[inline]
fn parse_ascii_or_devanagari_digits(s: &str, max_len: usize) -> Option<u32> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut val = 0u32;
    let mut count = 0usize;
    for c in trimmed.chars() {
        let d = if c.is_ascii_digit() {
            c as u8 - b'0'
        } else if let Some(b) = devanagari_digit_to_ascii(c) {
            b - b'0'
        } else {
            return None;
        };
        count += 1;
        if count > max_len {
            return None;
        }
        val = val.checked_mul(10)?.checked_add(d as u32)?;
    }
    Some(val)
}

#[inline]
fn parse_u16_1_to_999(s: &str) -> Option<u16> {
    let v = parse_ascii_or_devanagari_digits(s, 3)?;
    (1..=999).contains(&v).then_some(v as u16)
}

#[inline]
fn parse_reg_number_opt(reg_str: &str) -> Option<u32> {
    let n = parse_ascii_or_devanagari_digits(reg_str, 4)?;
    (1..=9999).contains(&n).then_some(n)
}

fn parse_vehicle_number_fast(raw: &str) -> Option<VehicleNumber> {
    let (tokens, len) = tokenize_plate_stack(raw)?;
    if len < 4 {
        return None;
    }
    let reg_str = tokens[len - 1];
    let cat_str = tokens[len - 2];
    let group_str = tokens[len - 3];

    let registration_number = parse_reg_number_opt(reg_str)?;
    let vehicle_category = VehicleCategory::from_str_opt(cat_str)?;
    let group_code = GroupCode(parse_u16_1_to_999(group_str)?);

    let prefix_tokens = &tokens[..len - 3];
    if prefix_tokens.is_empty() {
        return None;
    }
    if prefix_tokens.len() == 1 {
        // Keep 4-token zonal plates (e.g. "Koshi-23-KHA-5555") distinct from provincial shorthand
        // like "P4-23-KHA-5555" or "Ko.Pra-23-KHA-5555".
        if let Some(state) = VehicleState::parse_zonal_opt(prefix_tokens[0]) {
            return Some(VehicleNumber::new(
                state,
                None,
                group_code,
                vehicle_category,
                registration_number,
            ));
        }
        let state = VehicleState::parse_provincial_tokens_opt(prefix_tokens)?;
        return Some(VehicleNumber::new(
            state,
            None,
            group_code,
            vehicle_category,
            registration_number,
        ));
    }
    let office_str = prefix_tokens[prefix_tokens.len() - 1];
    if let (Some(state), Some(office_num)) = (
        VehicleState::parse_provincial_tokens_opt(&prefix_tokens[..prefix_tokens.len() - 1]),
        parse_u16_1_to_999(office_str),
    ) {
        return Some(VehicleNumber::new(
            state,
            Some(TransportOffice(office_num)),
            group_code,
            vehicle_category,
            registration_number,
        ));
    }
    // 4-token provincial plate missing transport office code (e.g. "Ko Pra-23-KHA-5555", "Province-4-23-KHA-5555").
    let state = VehicleState::parse_provincial_tokens_opt(prefix_tokens)?;
    Some(VehicleNumber::new(
        state,
        None,
        group_code,
        vehicle_category,
        registration_number,
    ))
}

#[cold]
#[inline(never)]
fn from_str_err_slow(s: &str) -> Result<VehicleNumber, VehicleParseError> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err(VehicleParseError::EmptyInput);
    }
    if trimmed.starts_with('-') || trimmed.ends_with('-') || trimmed.contains("--") {
        return Err(VehicleParseError::InvalidFormat(s.to_string()));
    }
    let mut tokens = Vec::with_capacity(8);
    for segment in trimmed.split('-') {
        let segment = segment.trim();
        if segment.is_empty() {
            return Err(VehicleParseError::InvalidFormat(s.to_string()));
        }
        for word in segment.split_whitespace() {
            tokens.push(word);
        }
    }
    if tokens.len() < 4 {
        return Err(VehicleParseError::InvalidFormat(s.to_string()));
    }
    let len = tokens.len();
    let reg_str = tokens[len - 1];
    let cat_str = tokens[len - 2];
    let group_str = tokens[len - 3];
    let registration_number = parse_reg_number_opt(reg_str)
        .ok_or_else(|| VehicleParseError::InvalidRegistrationNumber(reg_str.to_string()))?;
    let vehicle_category = VehicleCategory::from_str(cat_str)?;
    let group_code = GroupCode::from_str(group_str)?;
    let prefix_tokens = &tokens[..len - 3];
    if prefix_tokens.is_empty() {
        return Err(VehicleParseError::InvalidFormat(s.to_string()));
    }
    if prefix_tokens.len() == 1 {
        let state = VehicleState::parse_zonal(prefix_tokens[0])?;
        return Ok(VehicleNumber::new(
            state,
            None,
            group_code,
            vehicle_category,
            registration_number,
        ));
    }
    let possible_office_str = prefix_tokens[prefix_tokens.len() - 1];
    let state_part = prefix_tokens[..prefix_tokens.len() - 1].join(" ");
    let state = VehicleState::parse_provincial(&state_part)?;
    let office = TransportOffice::from_str(possible_office_str)?;
    Ok(VehicleNumber::new(
        state,
        Some(office),
        group_code,
        vehicle_category,
        registration_number,
    ))
}

impl FromStr for VehicleNumber {
    type Err = VehicleParseError;

    #[inline]
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if let Some(vn) = parse_vehicle_number_fast(s) {
            return Ok(vn);
        }
        from_str_err_slow(s)
    }
}

impl TryFrom<&str> for VehicleNumber {
    type Error = VehicleParseError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        VehicleNumber::from_str(value)
    }
}

impl TryFrom<String> for VehicleNumber {
    type Error = VehicleParseError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        VehicleNumber::from_str(&value)
    }
}

impl fmt::Display for VehicleNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.transport_office {
            Some(office) => write!(
                f,
                "{}-{}-{}-{}-{}",
                self.vehicle_state,
                office,
                self.group_code,
                self.vehicle_category,
                self.registration_number
            ),
            None => write!(
                f,
                "{}-{}-{}-{}",
                self.vehicle_state,
                self.group_code,
                self.vehicle_category,
                self.registration_number
            ),
        }
    }
}

/// Pure read-only parser helper returning `None` when a plate string is non-standard or unparseable.
#[inline]
pub fn parse_vehicle_number(raw: &str) -> Option<VehicleNumber> {
    parse_vehicle_number_fast(raw)
}

/// Validates traditional Nepal zonal/provincial plates AND embossed/modern TQMS provincial
/// formats such as `State-1-H1-HH-3434`, `State-4-E-AA-5699`, `State-2-H1-OO-4545`,
/// and `Bagmati-01-HN-9866`, while rejecting blank, junk, numeric-only, and placeholder values.
pub fn is_valid_vehicle_plate(raw: &str) -> bool {
    if parse_vehicle_number_fast(raw).is_some() {
        return true;
    }
    let Some((tokens, len)) = tokenize_plate_stack(raw) else {
        return false;
    };
    if len < 3 {
        return false;
    }
    if parse_reg_number_opt(tokens[len - 1]).is_none() {
        return false;
    }
    let series = tokens[len - 2];
    if series.is_empty()
        || series.len() > 3
        || !series.bytes().all(|b| b.is_ascii_alphabetic())
    {
        return false;
    }
    let prefix = &tokens[..len - 2];
    if prefix.is_empty() || prefix.len() > 4 {
        return false;
    }
    for split in 1..=prefix.len() {
        let state_part = &prefix[..split];
        let lot_part = &prefix[split..];
        if lot_part.len() > 2 {
            continue;
        }
        let lot_valid = lot_part.iter().all(|lot| {
            if lot.is_empty() || lot.len() > 3 || !lot.bytes().all(|b| b.is_ascii_alphanumeric()) {
                return false;
            }
            if lot.bytes().all(|b| b.is_ascii_digit()) {
                parse_u16_1_to_999(lot).is_some()
            } else {
                true
            }
        });
        if !lot_valid {
            continue;
        }
        if VehicleState::parse_provincial_tokens_opt(state_part).is_some() {
            return true;
        }
        if !lot_part.is_empty()
            && state_part.len() == 1
            && VehicleState::parse_zonal_opt(state_part[0]).is_some()
        {
            return true;
        }
    }
    false
}

/// Returns the canonical plate representation (e.g. `"Province-4-15-23-KHA-5555"` or `"BA-23-KHA-5555"`).
pub fn canonical_vehicle_number(raw: &str) -> Option<String> {
    parse_vehicle_number_fast(raw).map(|vn| vn.to_string())
}

/// Formats the canonical uppercase alphanumeric key for `vn` into a 32-byte stack buffer
/// with zero heap allocations.
#[inline]
pub fn canonical_normalized_key_stack_from_parsed<'a>(
    vn: &VehicleNumber,
    buf: &'a mut [u8; 32],
) -> &'a str {
    let mut len = 0usize;
    let state_bytes = vn.vehicle_state.canonical_upper_key_str().as_bytes();
    buf[..state_bytes.len()].copy_from_slice(state_bytes);
    len += state_bytes.len();

    let mut ibuf = itoa::Buffer::new();
    if let Some(office) = vn.transport_office {
        let s = ibuf.format(office.0).as_bytes();
        buf[len..len + s.len()].copy_from_slice(s);
        len += s.len();
    }
    let gs = ibuf.format(vn.group_code.0).as_bytes();
    buf[len..len + gs.len()].copy_from_slice(gs);
    len += gs.len();

    let cat_bytes = vn.vehicle_category.as_upper_str().as_bytes();
    buf[len..len + cat_bytes.len()].copy_from_slice(cat_bytes);
    len += cat_bytes.len();

    let rs = ibuf.format(vn.registration_number).as_bytes();
    buf[len..len + rs.len()].copy_from_slice(rs);
    len += rs.len();

    // SAFETY: state, digits, and category are all pure ASCII.
    unsafe { std::str::from_utf8_unchecked(&buf[..len]) }
}

/// Parses `raw` and formats its canonical uppercase alphanumeric key into `buf` on the stack
/// with zero heap allocations.
#[inline]
pub fn canonical_normalized_key_stack<'a>(raw: &str, buf: &'a mut [u8; 32]) -> Option<&'a str> {
    let vn = parse_vehicle_number_fast(raw)?;
    Some(canonical_normalized_key_stack_from_parsed(&vn, buf))
}

/// Appends the canonical uppercase alphanumeric key for `raw` into `out` without intermediate
/// allocations; returns `true` if `raw` parsed as a valid plate.
#[inline]
pub fn canonical_normalized_key_into(raw: &str, out: &mut String) -> bool {
    let mut buf = [0u8; 32];
    if let Some(key) = canonical_normalized_key_stack(raw, &mut buf) {
        out.push_str(key);
        true
    } else {
        false
    }
}

/// Returns an uppercase alphanumeric key derived from the canonical `VehicleNumber`
/// (e.g. `"Ga Pra 15-23-KHA-5555"` -> `"PROVINCE41523KHA5555"`).
#[inline]
pub fn canonical_normalized_key(raw: &str) -> Option<String> {
    let mut buf = [0u8; 32];
    canonical_normalized_key_stack(raw, &mut buf).map(str::to_owned)
}

/// Checks whether two plate strings represent the exact same structured `VehicleNumber`.
pub fn are_equivalent_vehicle_numbers(a: &str, b: &str) -> bool {
    matches!(
        (parse_vehicle_number(a), parse_vehicle_number(b)),
        (Some(va), Some(vb)) if va == vb
    )
}

/// Checks whether two parsed plates represent a Zonal <-> Provincial re-registration transition
/// preserving `group_code`, `vehicle_category`, and `registration_number`.
pub fn is_zone_to_province_transition_parsed(a: &VehicleNumber, b: &VehicleNumber) -> bool {
    let crossed_system = (a.vehicle_state.is_zonal() && b.vehicle_state.is_provincial())
        || (a.vehicle_state.is_provincial() && b.vehicle_state.is_zonal());
    crossed_system
        && a.group_code == b.group_code
        && a.vehicle_category == b.vehicle_category
        && a.registration_number == b.registration_number
}

/// Checks whether two plate strings represent a Zonal <-> Provincial re-registration transition.
pub fn is_zone_to_province_transition(a: &str, b: &str) -> bool {
    matches!(
        (parse_vehicle_number(a), parse_vehicle_number(b)),
        (Some(va), Some(vb)) if is_zone_to_province_transition_parsed(&va, &vb)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_example_plates_and_canonical_equivalence() {
        let examples = [
            // Provincial & State formats for Province 4 (Gandaki)
            "Province-4-15-23-KHA-5555",
            "Ga Pra 15-23-KHA-5555",
            "Ga-Pra-15-23-KHA-5555",
            "Gandaki Pradesh 15 23 KHA 5555",
            "State-4-15-23-KHA-5555",
            "P4-15-23-KHA-5555",
            // Other provinces
            "Ko Pra 01-02-CHA-1234",
            "Province-1-1-2-CHA-1234",
            "Madhesh Pradesh 02-10-PA-9999",
            "Ba Pra 01-025-CHA-4321",
            "Lu Pra 01-001-KHA-7777",
            "Ka Pra 02-001-GA-1111",
            "Su Pa Pra 01-002-PA-8888",
            // Zonal formats
            "Ba 23 KHA 5555",
            "BA-23-KHA-5555",
            "Bagmati 23 KHA 5555",
            "Na 1 KHA 1234",
            "Narayani-1-KHA-1234",
            "Ga 2 CHA 4444",
        ];

        for input in examples {
            assert!(
                VehicleNumber::from_str(input).is_ok(),
                "Expected valid parse for {input}"
            );
        }

        // Verify that Province-4-15-23-KHA-5555 and Ga Pra 15-23-KHA-5555 produce the exact same VehicleNumber & generic string
        let v1: VehicleNumber = "Province-4-15-23-KHA-5555".parse().unwrap();
        let v2: VehicleNumber = "Ga Pra 15-23-KHA-5555".parse().unwrap();
        assert_eq!(v1, v2);
        assert_eq!(v1.to_string(), "Province-4-15-23-KHA-5555");
        assert_eq!(v1.to_string(), v2.to_string());
    }

    #[test]
    fn test_helper_functions_and_zone_province_transition() {
        assert_eq!(
            canonical_vehicle_number("Ga Pra 15-23-KHA-5555").as_deref(),
            Some("Province-4-15-23-KHA-5555")
        );
        assert_eq!(
            canonical_normalized_key("Ga Pra 15-23-KHA-5555").as_deref(),
            Some("PROVINCE41523KHA5555")
        );
        assert_eq!(
            canonical_normalized_key("Bagmati 23 KHA 5555").as_deref(),
            Some("BA23KHA5555")
        );
        assert!(are_equivalent_vehicle_numbers(
            "Province-4-15-23-KHA-5555",
            "Ga Pra 15-23-KHA-5555"
        ));
        assert!(!are_equivalent_vehicle_numbers(
            "Province-4-15-23-KHA-5555",
            "BA-23-KHA-5555"
        ));
        assert!(is_zone_to_province_transition(
            "BA-23-KHA-5555",
            "Province-3-01-23-KHA-5555"
        ));
        assert!(!is_zone_to_province_transition(
            "BA-23-KHA-5555",
            "Province-3-01-99-KHA-5555"
        ));
        assert!(!is_zone_to_province_transition(
            "Province-4-15-23-KHA-5555",
            "Ga Pra 15-23-KHA-5555"
        ));
    }

    #[test]
    fn test_provincial_and_state_equivalence() {
        let inputs = [
            "Province-4-15-23-KHA-5555",
            "Ga Pra 15-23-KHA-5555",
            "Ga-Pra-15-23-KHA-5555",
            "Gandaki Pradesh 15-23-KHA-5555",
            "Gandaki Province 15 23 KHA 5555",
            "State-4-15-23-KHA-5555",
            "Pradesh-4-15-23-KHA-5555",
            "P4-15-23-KHA-5555",
            "ga pra 015-023-kha-5555",
        ];

        let expected = VehicleNumber::new(
            VehicleState::P4,
            Some(TransportOffice(15)),
            GroupCode(23),
            VehicleCategory::KHA,
            5555,
        );

        for input in inputs {
            let parsed: VehicleNumber = input.parse().expect(input);
            assert_eq!(parsed, expected, "Failed struct equality for {input}");
            assert_eq!(
                parsed.to_string(),
                "Province-4-15-23-KHA-5555",
                "Failed canonical string for {input}"
            );
        }
    }

    #[test]
    fn test_all_seven_provinces() {
        let cases = [
            ("Ko Pra 1-2-PA-1000", "Province-1-1-2-PA-1000", VehicleState::P1),
            ("Ma Pra 2-3-KHA-2000", "Province-2-2-3-KHA-2000", VehicleState::P2),
            ("Ba Pra 3-4-CHA-3000", "Province-3-3-4-CHA-3000", VehicleState::P3),
            ("Ga Pra 4-5-GA-4000", "Province-4-4-5-GA-4000", VehicleState::P4),
            ("Lu Pra 5-6-JA-5000", "Province-5-5-6-JA-5000", VehicleState::P5),
            ("Ka Pra 6-7-BA-6000", "Province-6-6-7-BA-6000", VehicleState::P6),
            ("Su Pa Pra 7-8-HA-7000", "Province-7-7-8-HA-7000", VehicleState::P7),
        ];

        for (input, expected_str, expected_state) in cases {
            let parsed: VehicleNumber = input.parse().expect(input);
            assert_eq!(parsed.vehicle_state, expected_state);
            assert_eq!(parsed.to_string(), expected_str);
        }
    }

    #[test]
    fn test_zonal_format_equivalence() {
        let z1: VehicleNumber = "Ba 23 KHA 5555".parse().unwrap();
        let z2: VehicleNumber = "BA-23-KHA-5555".parse().unwrap();
        let z3: VehicleNumber = "Bagmati-23-Kha-5555".parse().unwrap();

        assert_eq!(z1, z2);
        assert_eq!(z2, z3);
        assert_eq!(z1.transport_office, None);
        assert_eq!(z1.vehicle_state, VehicleState::Bagmati);
        assert_eq!(z1.to_string(), "BA-23-KHA-5555");
    }

    #[test]
    fn test_breaking_empty_and_whitespace_inputs() {
        let empty_cases = ["", " ", "   ", "\t", "\n", " \t\n "];
        for input in empty_cases {
            assert_eq!(
                VehicleNumber::from_str(input),
                Err(VehicleParseError::EmptyInput),
                "Expected EmptyInput for {input:?}"
            );
        }
    }

    #[test]
    fn test_breaking_malformed_delimiters_and_segment_counts() {
        let invalid_format_cases = [
            "-",
            "--",
            "---",
            // Leading or trailing hyphens
            "-Province-4-15-23-KHA-5555",
            "Province-4-15-23-KHA-5555-",
            "-BA-23-KHA-5555-",
            // Double/consecutive hyphens or empty hyphenated segments
            "Province--4-15-23-KHA-5555",
            "Province-4--15-23-KHA-5555",
            "Province-4-15-23-KHA--5555",
            "Ga Pra - - 15-23-KHA-5555",
            "BA--23-KHA-5555",
            // Too few segments (< 4 tokens)
            "5555",
            "KHA-5555",
            "23-KHA-5555",
            "Province-4-5555",
            "Ga KHA 5555",
            // No delimiters at all
            "Province41523KHA5555",
            "BA23KHA5555",
        ];

        for input in invalid_format_cases {
            assert!(
                matches!(
                    VehicleNumber::from_str(input),
                    Err(VehicleParseError::InvalidFormat(_))
                ),
                "Expected InvalidFormat for {input:?}, got {:?}",
                VehicleNumber::from_str(input)
            );
        }
    }

    #[test]
    fn test_breaking_invalid_provinces_and_zones() {
        let invalid_state_cases = [
            // Out-of-range province numbers (Nepal only has Provinces 1..=7)
            "Province-0-15-23-KHA-5555",
            "Province-8-15-23-KHA-5555",
            "Province-99-15-23-KHA-5555",
            "Pradesh-0-15-23-KHA-5555",
            "Pradesh-8-15-23-KHA-5555",
            "State-0-15-23-KHA-5555",
            "State-8-15-23-KHA-5555",
            "P0-15-23-KHA-5555",
            "P8-15-23-KHA-5555",
            // Non-existent province/zone names (e.g. cities/districts instead of zones/provinces)
            "Kathmandu-15-23-KHA-5555",
            "Pokhara-23-KHA-5555",
            "Chitwan-23-KHA-5555",
            "Everest-15-23-KHA-5555",
            "XYZ-23-KHA-5555",
            // Purely Zonal codes mistakenly given a 5th transport-office segment
            "BA-15-23-KHA-5555",
            "ME-15-23-KHA-5555",
            "Mechi-15-23-KHA-5555",
            "Narayani-15-23-KHA-5555",
            // Special characters / punctuation injected into state or zone
            "Ga$Pra-15-23-KHA-5555",
            "Province_4-15-23-KHA-5555",
            "B@A-23-KHA-5555",
            // Extra numeric token in prefix
            "Province-4-10-15-23-KHA-5555",
        ];

        for input in invalid_state_cases {
            assert!(
                matches!(
                    VehicleNumber::from_str(input),
                    Err(VehicleParseError::InvalidStateOrZone(_))
                ),
                "Expected InvalidStateOrZone for {input:?}, got {:?}",
                VehicleNumber::from_str(input)
            );
        }

        // Provincial plate missing transport office code (now parsed with transport_office = None,
        // while keeping 4-token zonal "Koshi-23-KHA-5555" distinct from "Ko Pra-23-KHA-5555")
        let p4_no_office: VehicleNumber = "Province-4-23-KHA-5555".parse().unwrap();
        assert_eq!(p4_no_office.vehicle_state, VehicleState::P4);
        assert_eq!(p4_no_office.transport_office, None);
        let ga_no_office: VehicleNumber = "Ga-Pra-23-KHA-5555".parse().unwrap();
        assert_eq!(p4_no_office, ga_no_office);
        let p4_short: VehicleNumber = "P4-23-KHA-5555".parse().unwrap();
        assert_eq!(p4_no_office, p4_short);
        let koshi_zonal: VehicleNumber = "Koshi-23-KHA-5555".parse().unwrap();
        let ko_pra_no_office: VehicleNumber = "Ko Pra-23-KHA-5555".parse().unwrap();
        assert_eq!(koshi_zonal.vehicle_state, VehicleState::Koshi);
        assert_eq!(ko_pra_no_office.vehicle_state, VehicleState::P1);
        assert_ne!(koshi_zonal, ko_pra_no_office);
        // Dotted shorthand now supported
        assert_eq!(
            VehicleNumber::from_str("Ga.Pra-15-23-KHA-5555").unwrap(),
            VehicleNumber::from_str("Province-4-15-23-KHA-5555").unwrap()
        );
        // Devanagari & shorthand province tokens equivalent to Province-1
        for variant in [
            "Province-1-01-001-KA-1234",
            "Ko Pra-01-001-KA-1234",
            "Ko.Pra-01-001-KA-1234",
            "Ko. Pra.-01-001-KA-1234",
            "को प्र-०१-००१-क-१२३४",
            "प्रदेश १-01-001-KA-1234",
            "प्र १-01-001-KA-1234",
            "P.1-01-001-KA-1234",
            "Pr.1-01-001-KA-1234",
            "PRA1-01-001-KA-1234",
            "PRA01-01-001-KA-1234",
            "PRO1-01-001-KA-1234",
            "PR1-01-001-KA-1234",
            "KOP-01-001-KA-1234",
            "NO1-01-001-KA-1234",
        ] {
            let parsed: VehicleNumber = variant.parse().unwrap_or_else(|e| panic!("failed {variant}: {e}"));
            assert_eq!(parsed.vehicle_state, VehicleState::P1, "state for {variant}");
            assert_eq!(parsed.to_string(), "Province-1-1-1-KA-1234", "canonical for {variant}");
        }
        assert_eq!(
            VehicleNumber::from_str("लु-५४८-ग-६२३७").unwrap().to_string(),
            "LU-548-GA-6237"
        );
    }

    #[test]
    fn test_breaking_invalid_transport_office() {
        let invalid_office_cases = [
            // Zero office code
            "Province-4-0-23-KHA-5555",
            "Province-4-00-23-KHA-5555",
            "Ga Pra 000-23-KHA-5555",
            // Non-numeric office code
            "Province-4-AB-23-KHA-5555",
            "Ga Pra 15A-23-KHA-5555",
            // Over 3 digits / u16 overflow
            "Province-4-1000-23-KHA-5555",
            "Province-4-99999-23-KHA-5555",
        ];

        for input in invalid_office_cases {
            assert!(
                matches!(
                    VehicleNumber::from_str(input),
                    Err(VehicleParseError::InvalidTransportOffice(_))
                ),
                "Expected InvalidTransportOffice for {input:?}, got {:?}",
                VehicleNumber::from_str(input)
            );
        }
    }

    #[test]
    fn test_breaking_invalid_group_code() {
        let invalid_group_cases = [
            // Zero group/lot code
            "Province-4-15-0-KHA-5555",
            "Province-4-15-00-KHA-5555",
            "BA-0-KHA-5555",
            // Non-numeric group/lot code (including missing numbers after 2-word province prefix)
            "Province-4-15-XY-KHA-5555",
            "Ga Pra 15-23B-KHA-5555",
            "Ga Pra KHA 5555",
            "BA-LOT-KHA-5555",
            // Over 3 digits / u16 overflow
            "Province-4-15-1000-KHA-5555",
            "BA-70000-KHA-5555",
        ];

        for input in invalid_group_cases {
            assert!(
                matches!(
                    VehicleNumber::from_str(input),
                    Err(VehicleParseError::InvalidGroupCode(_))
                ),
                "Expected InvalidGroupCode for {input:?}, got {:?}",
                VehicleNumber::from_str(input)
            );
        }
    }

    #[test]
    fn test_breaking_invalid_vehicle_category() {
        let invalid_category_cases = [
            // Unknown letter combinations
            "Province-4-15-23-XYZ-5555",
            "Province-4-15-23-K-5555",
            "Province-4-15-23-KHAA-5555",
            "Ga Pra 15-23-ZZ-5555",
            "BA-23-Q-5555",
            // Numeric category
            "Province-4-15-23-12-5555",
            "BA-23-99-5555",
            // Category with punctuation
            "Province-4-15-23-KH@-5555",
        ];

        for input in invalid_category_cases {
            assert!(
                matches!(
                    VehicleNumber::from_str(input),
                    Err(VehicleParseError::InvalidCategory(_))
                ),
                "Expected InvalidCategory for {input:?}, got {:?}",
                VehicleNumber::from_str(input)
            );
        }
    }

    #[test]
    fn test_breaking_invalid_registration_number() {
        let invalid_reg_cases = [
            // Zero registration number (plates start at 1)
            "Province-4-15-23-KHA-0",
            "Province-4-15-23-KHA-0000",
            "BA-23-KHA-0",
            // More than 4 digits (> 9999 or 5-digit zero-padded)
            "Province-4-15-23-KHA-10000",
            "Province-4-15-23-KHA-05555",
            "Province-4-15-23-KHA-99999999999",
            "BA-23-KHA-12345",
            // Non-numeric / alphanumeric registration numbers
            "Province-4-15-23-KHA-55A5",
            "Province-4-15-23-KHA-ABCD",
            "BA-23-KHA-55.5",
            "BA-23-KHA-+555",
        ];

        for input in invalid_reg_cases {
            assert!(
                matches!(
                    VehicleNumber::from_str(input),
                    Err(VehicleParseError::InvalidRegistrationNumber(_))
                ),
                "Expected InvalidRegistrationNumber for {input:?}, got {:?}",
                VehicleNumber::from_str(input)
            );
        }
    }

    #[test]
    fn test_breaking_swapped_component_order() {
        // Swapped category and group code: "KHA" is in group position and "23" is in category position
        assert!(matches!(
            VehicleNumber::from_str("Province-4-15-KHA-23-5555"),
            Err(VehicleParseError::InvalidCategory(_))
        ));

        // Reversed plate order
        assert!(VehicleNumber::from_str("5555-KHA-23-15-Province-4").is_err());
        assert!(VehicleNumber::from_str("5555-KHA-23-BA").is_err());
    }

    #[test]
    fn test_canonical_normalized_key_variants_and_whitespace() {
        assert_eq!(
            canonical_normalized_key("  Province - 3 - 01 - 23 - KHA - 0055 "),
            Some("PROVINCE3123KHA55".to_string())
        );
        assert_eq!(
            canonical_normalized_key("BA-1-PA-0001"),
            Some("BA1PA1".to_string())
        );
        assert_eq!(canonical_normalized_key("   ---  "), None);
        let mut buf = [0u8; 32];
        assert_eq!(
            canonical_normalized_key_stack("Ga Pra 15-23-KHA-5555", &mut buf),
            Some("PROVINCE41523KHA5555")
        );
        let mut into_out = String::from("plate:");
        assert!(canonical_normalized_key_into("BA-1-PA-0001", &mut into_out));
        assert_eq!(into_out, "plate:BA1PA1");
        assert!(!canonical_normalized_key_into("invalid", &mut into_out));
        assert_eq!(into_out, "plate:BA1PA1");
    }

    #[test]
    fn perf_narayani_plate_hot_paths() {
        let samples = [
            "Province-4-15-23-KHA-5555",
            "BA-12-PA-3456",
            "Ga Pra-12-12-GHA-1223",
            "लु-५४८-ग-६२३७",
        ];
        let iters = 15_000usize;
        let t0 = std::time::Instant::now();
        let mut sink = 0usize;
        for i in 0..iters {
            let s = samples[i & 3];
            if let Some(parsed) = parse_vehicle_number(s) {
                sink = sink.wrapping_add(parsed.registration_number as usize);
            }
            if let Some(k) = canonical_normalized_key(s) {
                sink = sink.wrapping_add(k.len());
            }
        }
        let elapsed = t0.elapsed();
        assert!(std::hint::black_box(sink) > 0);
        let total_ms = elapsed.as_secs_f64() * 1000.0;
        let avg_us = (elapsed.as_secs_f64() * 1_000_000.0) / iters as f64;
        let ops_per_sec = iters as f64 / elapsed.as_secs_f64().max(1e-9);
        println!(
            "[PERF][narayani-plate] parse_and_canonical iters={iters} total_ms={total_ms:.2} avg_us={avg_us:.3} ops_per_sec={ops_per_sec:.1}"
        );
    }

    #[test]
    fn test_be26_is_valid_vehicle_plate_accepts_embossed_and_rejects_junk() {
        for valid in [
            "State-1-H1-HH-3434",
            "State-4-E-AA-5699",
            "State-2-H1-OO-4545",
            "RA-9-GA-9990",
            "NA-6-KHA-5702",
        ] {
            assert!(is_valid_vehicle_plate(valid), "expected valid plate: {valid}");
        }
        for invalid in ["", "   ", "N/A", "12345", "UNKNOWN"] {
            assert!(!is_valid_vehicle_plate(invalid), "expected invalid plate: {invalid}");
        }
    }
}
